"""A4 - content-hash cache.

Document model (one document per distinct file *content*):

    analysis_cache/{sha256}
        sha256        str        document id repeated as a field
        filenames     [str]      every name this content has been uploaded under
        first_filename str
        created_at    timestamp  first time the content was analysed
        updated_at    timestamp  last time a result was added (A5 watermark)
        size_bytes    int
        analyses      map        {word_freq: [...], start_words: [...], sentence_stats: {...}}

    analysis_events/{auto-id}     (append-only request log, used for hit/miss statistics)
        event_id, sha256, filename, cache_hit, status, analyses[], duration_ms, event_ts

Two interchangeable back-ends implement the same small interface, so the same
service code runs against Firestore in the cloud and SQLite on a laptop.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Iterable, Optional

CACHE_COLLECTION = "analysis_cache"
EVENT_COLLECTION = "analysis_events"


def sha256_bytes(data: bytes) -> str:
    """SHA-256 of the raw file bytes (never the filename)."""
    return hashlib.sha256(data).hexdigest()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_event(sha256: str, filename: str, cache_hit: bool, status: str,
              analyses: Iterable[str], duration_ms: float) -> dict:
    return {"event_id": uuid.uuid4().hex, "sha256": sha256, "filename": filename,
            "cache_hit": cache_hit, "status": status, "analyses": sorted(analyses),
            "duration_ms": round(duration_ms, 3), "event_ts": utcnow()}


# ======================================================================= Firestore
class FirestoreCache:
    def __init__(self, project: str | None = None, client=None):
        from google.cloud import firestore  # imported lazily: not needed locally
        self._fs = firestore
        self.db = client or firestore.Client(project=project or None)

    def get(self, sha256: str) -> Optional[dict]:
        snap = self.db.collection(CACHE_COLLECTION).document(sha256).get()   # 1 read
        return snap.to_dict() if snap.exists else None

    def put(self, sha256: str, filename: str, size_bytes: int, analyses: dict,
            existing: Optional[dict]) -> None:
        now = utcnow()
        data = {"sha256": sha256, "size_bytes": size_bytes, "updated_at": now,
                "analyses": analyses,                                  # merged key-by-key
                "filenames": self._fs.ArrayUnion([filename])}
        if existing is None:
            data.update(first_filename=filename, created_at=now)
        self.db.collection(CACHE_COLLECTION).document(sha256).set(data, merge=True)  # 1 write

    def touch_filename(self, sha256: str, filename: str, existing: dict) -> None:
        """A duplicate under a new name: record the name, but only if it is new."""
        if filename in existing.get("filenames", []):
            return
        self.db.collection(CACHE_COLLECTION).document(sha256).set(
            {"filenames": self._fs.ArrayUnion([filename]), "updated_at": utcnow()}, merge=True)

    def log_event(self, event: dict) -> None:
        self.db.collection(EVENT_COLLECTION).document(event["event_id"]).set(event)

    # ---- used by the A5 pipeline (incremental extraction by timestamp) ----
    def changed_since(self, since: Optional[datetime]) -> list[dict]:
        q = self.db.collection(CACHE_COLLECTION)
        if since:
            q = q.where(filter=self._fs.FieldFilter("updated_at", ">", since))
        return [d.to_dict() for d in q.order_by("updated_at").stream()]

    def events_since(self, since: Optional[datetime]) -> list[dict]:
        q = self.db.collection(EVENT_COLLECTION)
        if since:
            q = q.where(filter=self._fs.FieldFilter("event_ts", ">", since))
        return [d.to_dict() for d in q.order_by("event_ts").stream()]


# ========================================================================== SQLite
class SqliteCache:
    """Local stand-in with identical behaviour (used for tests and demos)."""

    def __init__(self, path: str):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.path = path
        with self._c() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS analysis_cache(
                sha256 TEXT PRIMARY KEY, doc TEXT NOT NULL, updated_at TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS analysis_events(
                event_id TEXT PRIMARY KEY, doc TEXT NOT NULL, event_ts TEXT NOT NULL)""")
            c.execute("CREATE INDEX IF NOT EXISTS ix_cache_upd ON analysis_cache(updated_at)")
            c.execute("CREATE INDEX IF NOT EXISTS ix_event_ts ON analysis_events(event_ts)")

    def _c(self):
        c = sqlite3.connect(self.path, timeout=30)
        c.execute("PRAGMA journal_mode=WAL")
        return c

    @staticmethod
    def _dump(d: dict) -> str:
        return json.dumps(d, default=lambda o: o.isoformat() if isinstance(o, datetime) else str(o))

    @staticmethod
    def _load(s: str, ts_fields) -> dict:
        d = json.loads(s)
        for f in ts_fields:
            if d.get(f):
                d[f] = datetime.fromisoformat(d[f])
        return d

    def get(self, sha256: str) -> Optional[dict]:
        with self._c() as c:
            row = c.execute("SELECT doc FROM analysis_cache WHERE sha256=?", (sha256,)).fetchone()
        return self._load(row[0], ("created_at", "updated_at")) if row else None

    def put(self, sha256, filename, size_bytes, analyses, existing) -> None:
        now = utcnow()
        with self._c() as c:
            row = c.execute("SELECT doc FROM analysis_cache WHERE sha256=?", (sha256,)).fetchone()
            doc = json.loads(row[0]) if row else {"sha256": sha256, "first_filename": filename,
                                                  "created_at": now.isoformat(), "filenames": [],
                                                  "analyses": {}}
            doc["size_bytes"] = size_bytes
            doc["analyses"].update(analyses)
            if filename not in doc["filenames"]:
                doc["filenames"].append(filename)
            doc["updated_at"] = now.isoformat()
            c.execute("INSERT OR REPLACE INTO analysis_cache VALUES (?,?,?)",
                      (sha256, json.dumps(doc), doc["updated_at"]))

    def touch_filename(self, sha256, filename, existing) -> None:
        if filename in existing.get("filenames", []):
            return
        with self._c() as c:
            row = c.execute("SELECT doc FROM analysis_cache WHERE sha256=?", (sha256,)).fetchone()
            doc = json.loads(row[0])
            doc["filenames"].append(filename)
            doc["updated_at"] = utcnow().isoformat()
            c.execute("INSERT OR REPLACE INTO analysis_cache VALUES (?,?,?)",
                      (sha256, json.dumps(doc), doc["updated_at"]))

    def log_event(self, event: dict) -> None:
        with self._c() as c:
            c.execute("INSERT OR REPLACE INTO analysis_events VALUES (?,?,?)",
                      (event["event_id"], self._dump(event), event["event_ts"].isoformat()))

    def changed_since(self, since):
        sql, args = "SELECT doc FROM analysis_cache", ()
        if since:
            sql, args = sql + " WHERE updated_at > ?", (since.isoformat(),)
        with self._c() as c:
            rows = c.execute(sql + " ORDER BY updated_at", args).fetchall()
        return [self._load(r[0], ("created_at", "updated_at")) for r in rows]

    def events_since(self, since):
        sql, args = "SELECT doc FROM analysis_events", ()
        if since:
            sql, args = sql + " WHERE event_ts > ?", (since.isoformat(),)
        with self._c() as c:
            rows = c.execute(sql + " ORDER BY event_ts", args).fetchall()
        return [self._load(r[0], ("event_ts",)) for r in rows]


def make_cache(backend: str | None = None, **kw):
    """Factory: the backend is chosen by CACHE_BACKEND (firestore | sqlite)."""
    from . import config
    backend = backend or config.CACHE_BACKEND
    if backend == "sqlite":
        return SqliteCache(kw.get("path") or os.path.join(config.LOCAL_DB_DIR, "cache.sqlite"))
    return FirestoreCache(project=config.PROJECT or None)
