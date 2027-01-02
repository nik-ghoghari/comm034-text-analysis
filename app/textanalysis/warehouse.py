"""A5 - data-warehouse back-ends (BigQuery in the cloud, SQLite locally).

Warehouse (tabular) model, flattened from the Firestore document model:

    files              1 row per distinct content hash   (sha256 PK)
    word_frequencies   1 row per (sha256, rank)          <- unnested from analyses.word_freq
    start_words        1 row per (sha256, rank)          <- unnested from analyses.start_words
    analysis_events    1 row per request, partitioned by day, clustered by sha256
    pipeline_runs      1 row per pipeline execution (audit trail + incremental watermark)
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime
from typing import Optional

SCHEMAS = {   # (name, type) pairs - shared by BigQuery DDL and SQLite DDL
    "files": [("sha256", "STRING"), ("first_filename", "STRING"), ("filenames", "STRING"),
              ("size_bytes", "INT64"), ("created_at", "TIMESTAMP"), ("updated_at", "TIMESTAMP"),
              ("sentence_count", "INT64"), ("mean_len", "FLOAT64"), ("median_len", "FLOAT64"),
              ("std_len", "FLOAT64")],
    "word_frequencies": [("sha256", "STRING"), ("rank", "INT64"), ("word", "STRING"), ("count", "INT64")],
    "start_words": [("sha256", "STRING"), ("rank", "INT64"), ("word", "STRING"), ("count", "INT64")],
    "analysis_events": [("event_id", "STRING"), ("sha256", "STRING"), ("filename", "STRING"),
                        ("cache_hit", "BOOL"), ("status", "STRING"), ("analyses", "STRING"),
                        ("duration_ms", "FLOAT64"), ("event_ts", "TIMESTAMP")],
    "pipeline_runs": [("run_id", "STRING"), ("trigger_type", "STRING"), ("started_at", "TIMESTAMP"),
                      ("finished_at", "TIMESTAMP"), ("files_loaded", "INT64"), ("events_loaded", "INT64"),
                      ("files_watermark", "TIMESTAMP"), ("events_watermark", "TIMESTAMP"),
                      ("status", "STRING")],
}
KEYS = {"files": "sha256", "analysis_events": "event_id", "pipeline_runs": "run_id"}


def _iso(v):
    return v.isoformat() if isinstance(v, datetime) else v


# ---------------------------------------------------------------- transformation
def transform(cache_docs: list[dict], events: list[dict]) -> dict[str, list[dict]]:
    """Firestore documents (nested) -> warehouse rows (flat). Pure function, unit-tested."""
    files, words, starts, ev = [], [], [], []
    for d in cache_docs:
        a = d.get("analyses", {})
        s = a.get("sentence_stats", {})
        files.append({"sha256": d["sha256"], "first_filename": d.get("first_filename"),
                      "filenames": json.dumps(d.get("filenames", [])), "size_bytes": d.get("size_bytes"),
                      "created_at": _iso(d.get("created_at")), "updated_at": _iso(d.get("updated_at")),
                      "sentence_count": s.get("sentence_count"), "mean_len": s.get("mean"),
                      "median_len": s.get("median"), "std_len": s.get("std_dev")})
        for i, w in enumerate(a.get("word_freq", []), 1):
            words.append({"sha256": d["sha256"], "rank": i, "word": w["word"], "count": w["count"]})
        for i, w in enumerate(a.get("start_words", []), 1):
            starts.append({"sha256": d["sha256"], "rank": i, "word": w["word"], "count": w["count"]})
    for e in events:
        ev.append({"event_id": e["event_id"], "sha256": e["sha256"], "filename": e["filename"],
                   "cache_hit": bool(e["cache_hit"]), "status": e["status"],
                   "analyses": ",".join(e.get("analyses", [])), "duration_ms": e["duration_ms"],
                   "event_ts": _iso(e["event_ts"])})
    return {"files": files, "word_frequencies": words, "start_words": starts, "analysis_events": ev}


# ================================================================== BigQuery
class BigQueryWarehouse:
    def __init__(self, project: str | None, dataset: str, client=None):
        from google.cloud import bigquery
        self.bq = bigquery
        self.client = client or bigquery.Client(project=project or None)
        self.dataset = f"{self.client.project}.{dataset}"

    def _t(self, name):
        return f"`{self.dataset}.{name}`"

    def _schema(self, name):
        return [self.bq.SchemaField(c, t) for c, t in SCHEMAS[name]]

    def _load_staging(self, table, rows):
        ref = f"{self.dataset}._stg_{table}"
        cfg = self.bq.LoadJobConfig(schema=self._schema(table), write_disposition="WRITE_TRUNCATE")
        self.client.load_table_from_json(rows, ref, job_config=cfg).result()
        return f"`{ref}`"

    def upsert(self, table: str, rows: list[dict]) -> None:
        """Idempotent MERGE on the table key: re-sending a row never duplicates it."""
        if not rows:
            return
        key, cols = KEYS[table], [c for c, _ in SCHEMAS[table]]
        stg = self._load_staging(table, rows)
        sets = ", ".join(f"T.{c}=S.{c}" for c in cols if c != key)
        self.client.query(f"""MERGE {self._t(table)} T USING {stg} S ON T.{key}=S.{key}
            WHEN MATCHED THEN UPDATE SET {sets}
            WHEN NOT MATCHED THEN INSERT ({', '.join(cols)}) VALUES ({', '.join('S.'+c for c in cols)})""").result()
        self.client.delete_table(stg.strip("`"), not_found_ok=True)

    def replace_children(self, table: str, shas: list[str], rows: list[dict]) -> None:
        if not shas:
            return
        cfg = self.bq.QueryJobConfig(query_parameters=[self.bq.ArrayQueryParameter("ids", "STRING", shas)])
        self.client.query(f"DELETE FROM {self._t(table)} WHERE sha256 IN UNNEST(@ids)", job_config=cfg).result()
        if rows:
            self.client.load_table_from_json(rows, f"{self.dataset}.{table}",
                job_config=self.bq.LoadJobConfig(schema=self._schema(table), write_disposition="WRITE_APPEND")).result()

    def last_watermarks(self):
        rows = list(self.client.query(f"""SELECT files_watermark, events_watermark FROM {self._t('pipeline_runs')}
            WHERE status='success' ORDER BY finished_at DESC LIMIT 1""").result())
        return (rows[0].files_watermark, rows[0].events_watermark) if rows else (None, None)

    def _q(self, sql):
        return [dict(r) for r in self.client.query(sql).result()]

    def stats(self) -> dict:
        t = self._t
        return {
            "totals": self._q(f"""SELECT (SELECT COUNT(*) FROM {t('files')}) AS distinct_files,
                COUNT(*) AS requests, COUNTIF(cache_hit) AS cache_hits, COUNTIF(NOT cache_hit) AS fresh,
                ROUND(AVG(IF(cache_hit, duration_ms, NULL)),2) AS avg_hit_ms,
                ROUND(AVG(IF(NOT cache_hit, duration_ms, NULL)),2) AS avg_fresh_ms
                FROM {t('analysis_events')}""")[0],
            "top_words": self._q(f"""SELECT word, SUM(count) AS total FROM {t('word_frequencies')}
                GROUP BY word ORDER BY total DESC, word LIMIT 15"""),
            "top_starts": self._q(f"""SELECT word, SUM(count) AS total FROM {t('start_words')}
                GROUP BY word ORDER BY total DESC, word LIMIT 10"""),
            "sentence": self._q(f"""SELECT ROUND(SUM(mean_len*sentence_count)/NULLIF(SUM(sentence_count),0),2) AS corpus_mean,
                ROUND(MIN(mean_len),2) AS min_file_mean, ROUND(MAX(mean_len),2) AS max_file_mean,
                SUM(sentence_count) AS sentences FROM {t('files')}""")[0],
            "per_file": self._q(f"""SELECT first_filename, sentence_count, mean_len, median_len, std_len
                FROM {t('files')} ORDER BY first_filename LIMIT 20"""),
            "per_day": self._q(f"""SELECT CAST(DATE(event_ts) AS STRING) AS day, COUNTIF(NOT cache_hit) AS fresh,
                COUNTIF(cache_hit) AS hits FROM {t('analysis_events')} GROUP BY day ORDER BY day DESC LIMIT 14"""),
            "last_run": (self._q(f"""SELECT run_id, trigger_type, CAST(finished_at AS STRING) AS finished_at, files_loaded,
                events_loaded, status FROM {t('pipeline_runs')} ORDER BY finished_at DESC LIMIT 1""") or [None])[0],
        }

    def record_run(self, row: dict) -> None:
        self.upsert("pipeline_runs", [row])


# ==================================================================== SQLite
_SQLITE_TYPES = {"STRING": "TEXT", "INT64": "INTEGER", "FLOAT64": "REAL", "BOOL": "INTEGER", "TIMESTAMP": "TEXT"}


class SqliteWarehouse:
    def __init__(self, path: str):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.path = path
        with self._c() as c:
            for name, cols in SCHEMAS.items():
                key = KEYS.get(name)
                ddl = ", ".join(f"{n} {_SQLITE_TYPES[t]}" + (" PRIMARY KEY" if n == key else "") for n, t in cols)
                c.execute(f"CREATE TABLE IF NOT EXISTS {name} ({ddl})")

    def _c(self):
        c = sqlite3.connect(self.path, timeout=30)
        c.row_factory = sqlite3.Row
        return c

    def upsert(self, table, rows):
        cols = [c for c, _ in SCHEMAS[table]]
        with self._c() as c:
            c.executemany(f"INSERT OR REPLACE INTO {table} ({','.join(cols)}) VALUES ({','.join('?'*len(cols))})",
                          [tuple(r.get(k) for k in cols) for r in rows])

    def replace_children(self, table, shas, rows):
        cols = [c for c, _ in SCHEMAS[table]]
        with self._c() as c:
            c.executemany(f"DELETE FROM {table} WHERE sha256=?", [(s,) for s in shas])
            c.executemany(f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join('?'*len(cols))})",
                          [tuple(r.get(k) for k in cols) for r in rows])

    def last_watermarks(self):
        with self._c() as c:
            r = c.execute("""SELECT files_watermark, events_watermark FROM pipeline_runs
                             WHERE status='success' ORDER BY finished_at DESC LIMIT 1""").fetchone()
        p = lambda v: datetime.fromisoformat(v) if v else None
        return (p(r[0]), p(r[1])) if r else (None, None)

    def _q(self, sql):
        with self._c() as c:
            return [dict(r) for r in c.execute(sql).fetchall()]

    def stats(self):
        return {
            "totals": self._q("""SELECT (SELECT COUNT(*) FROM files) AS distinct_files, COUNT(*) AS requests,
                COALESCE(SUM(cache_hit),0) AS cache_hits, COUNT(*)-COALESCE(SUM(cache_hit),0) AS fresh,
                ROUND(AVG(CASE WHEN cache_hit=1 THEN duration_ms END),2) AS avg_hit_ms,
                ROUND(AVG(CASE WHEN cache_hit=0 THEN duration_ms END),2) AS avg_fresh_ms FROM analysis_events""")[0],
            "top_words": self._q("SELECT word, SUM(count) AS total FROM word_frequencies GROUP BY word ORDER BY total DESC, word LIMIT 15"),
            "top_starts": self._q("SELECT word, SUM(count) AS total FROM start_words GROUP BY word ORDER BY total DESC, word LIMIT 10"),
            "sentence": self._q("""SELECT ROUND(SUM(mean_len*sentence_count)*1.0/NULLIF(SUM(sentence_count),0),2) AS corpus_mean,
                ROUND(MIN(mean_len),2) AS min_file_mean, ROUND(MAX(mean_len),2) AS max_file_mean,
                SUM(sentence_count) AS sentences FROM files""")[0],
            "per_file": self._q("SELECT first_filename, sentence_count, mean_len, median_len, std_len FROM files ORDER BY first_filename LIMIT 20"),
            "per_day": self._q("""SELECT date(event_ts) AS day, SUM(cache_hit=0) AS fresh, SUM(cache_hit=1) AS hits
                FROM analysis_events GROUP BY day ORDER BY day DESC LIMIT 14"""),
            "last_run": (self._q("""SELECT run_id, trigger_type, finished_at, files_loaded, events_loaded, status
                FROM pipeline_runs ORDER BY finished_at DESC LIMIT 1""") or [None])[0],
        }

    def record_run(self, row):
        self.upsert("pipeline_runs", [row])


def make_warehouse(backend: str | None = None):
    from . import config
    backend = backend or config.WAREHOUSE_BACKEND
    if backend == "sqlite":
        return SqliteWarehouse(os.path.join(config.LOCAL_DB_DIR, "warehouse.sqlite"))
    return BigQueryWarehouse(config.PROJECT or None, config.BQ_DATASET)
