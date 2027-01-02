"""A5 - incremental Firestore -> BigQuery transfer.

Strategy: incremental, watermark-based, idempotent.
  1. read the watermarks of the last *successful* run from pipeline_runs;
  2. pull only cache documents / events newer than (watermark - OVERLAP);
  3. transform nested documents to flat rows;
  4. MERGE (upsert) into the warehouse, so replaying an overlapping window is harmless;
  5. write a pipeline_runs row whose watermarks are the newest timestamps seen.
A failed run writes no 'success' row, so the next run simply retries the same window.
"""
from __future__ import annotations

import uuid
import os
from datetime import datetime, timedelta, timezone

from .cache import utcnow
from .warehouse import transform

def _overlap() -> timedelta:
    """Re-read this much history on every run to tolerate clock skew / late writes (default 60 s).
    Safe because every load is an idempotent MERGE; set PIPELINE_OVERLAP_SECONDS=0 to see pure increments."""
    return timedelta(seconds=float(os.environ.get("PIPELINE_OVERLAP_SECONDS", "60")))


def _max_ts(rows, field, fallback):
    vals = [r[field] for r in rows if r.get(field)]
    return max(vals) if vals else fallback


def run_pipeline(cache, warehouse, trigger: str = "manual", full_reload: bool = False) -> dict:
    run_id, started = uuid.uuid4().hex[:12], utcnow()
    f_wm, e_wm = (None, None) if full_reload else warehouse.last_watermarks()
    f_since = (f_wm - _overlap()) if f_wm else None
    e_since = (e_wm - _overlap()) if e_wm else None
    try:
        docs = cache.changed_since(f_since)
        events = cache.events_since(e_since)
        rows = transform(docs, events)
        shas = [d["sha256"] for d in docs]
        warehouse.upsert("files", rows["files"])
        warehouse.replace_children("word_frequencies", shas, rows["word_frequencies"])
        warehouse.replace_children("start_words", shas, rows["start_words"])
        warehouse.upsert("analysis_events", rows["analysis_events"])
        status, error = "success", None
        new_f = _max_ts(docs, "updated_at", f_wm)
        new_e = _max_ts(events, "event_ts", e_wm)
    except Exception as exc:                         # record the failure, keep old watermarks
        status, error, new_f, new_e = "failed", str(exc), f_wm, e_wm
        docs, events = [], []
    run = {"run_id": run_id, "trigger_type": trigger, "started_at": started.isoformat(),
           "finished_at": utcnow().isoformat(), "files_loaded": len(docs), "events_loaded": len(events),
           "files_watermark": new_f.isoformat() if new_f else None,
           "events_watermark": new_e.isoformat() if new_e else None, "status": status}
    warehouse.record_run(run)
    if error:
        run["error"] = error
    return run
