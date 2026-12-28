"""Orchestration: hash -> cache lookup -> (partial) analysis -> cache write -> event log.

This is the single code path used by the HTTP endpoint, the Cloud Storage
trigger and the Flask app, so behaviour (and cache semantics) cannot diverge.
"""
from __future__ import annotations

import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from typing import Sequence

from . import config
from .analysis import ALL_ANALYSES, run_analyses
from .cache import make_cache, new_event, sha256_bytes


def parse_analyses(value) -> tuple[str, ...]:
    """'all', None, 'word_freq,start_words' or a list -> validated tuple."""
    if value in (None, "", "all"):
        return ALL_ANALYSES
    names = value.split(",") if isinstance(value, str) else list(value)
    names = tuple(dict.fromkeys(n.strip() for n in names if n.strip()))
    bad = [n for n in names if n not in ALL_ANALYSES]
    if bad or not names:
        raise ValueError(f"unknown analysis {bad or value!r}; choose from {', '.join(ALL_ANALYSES)} or 'all'")
    return names


def process_bytes(data: bytes, filename: str, analyses: Sequence[str] = ALL_ANALYSES, cache=None) -> dict:
    """Analyse one file's bytes, using and updating the cache."""
    cache = cache or make_cache()
    analyses = parse_analyses(analyses)
    t0 = time.perf_counter()
    sha = sha256_bytes(data)                                  # hash the CONTENT
    doc = cache.get(sha)                                      # lookup key = hash
    cached = (doc or {}).get("analyses", {})
    missing = [a for a in analyses if a not in cached]

    if not missing:                                           # full hit: skip analysis
        status, hit = "cached", True
        cache.touch_filename(sha, filename, doc)
        results = {a: cached[a] for a in analyses}
    else:                                                     # miss, or only some analyses cached
        fresh = run_analyses(data.decode("utf-8", errors="replace"), missing)
        cache.put(sha, filename, len(data), fresh, doc)
        status, hit = ("partial" if cached and any(a in cached for a in analyses) else "analysed"), False
        results = {**{a: cached[a] for a in analyses if a in cached}, **fresh}

    ms = (time.perf_counter() - t0) * 1000
    cache.log_event(new_event(sha, filename, hit, status, analyses, ms))
    return {"filename": filename, "sha256": sha, "cache_hit": hit, "status": status,
            "analyses_run": missing, "duration_ms": round(ms, 2),
            "results": {a: results[a] for a in analyses}}


# --------------------------------------------------------------- parallel batches
def _worker(args):
    data, filename, analyses = args
    return process_bytes(data, filename, analyses)           # builds its own cache handle


def process_batch(files: list[tuple[str, bytes]], analyses=ALL_ANALYSES, remote=None,
                  workers: int | None = None) -> dict:
    """Analyse many files in parallel.

    * identical content inside one batch is analysed once (hash de-duplication);
    * ``remote`` (a callable) fans each unique file out to the cloud analyser
      function, one HTTP call per file, so Cloud Run scales out horizontally;
    * otherwise a local process pool is used (CPU-bound work, so processes not threads).
    """
    analyses = parse_analyses(analyses)
    workers = workers or config.MAX_WORKERS
    t0 = time.perf_counter()
    unique: dict[str, tuple[str, bytes]] = {}
    order: list[tuple[str, str]] = []                         # (filename, sha) in upload order
    for name, data in files:
        sha = sha256_bytes(data)
        order.append((name, sha))
        unique.setdefault(sha, (name, data))

    jobs = [(data, name, analyses) for name, data in unique.values()]
    if remote:
        with ThreadPoolExecutor(max_workers=min(workers, max(len(jobs), 1))) as ex:   # I/O bound: threads are right
            done = list(ex.map(lambda j: remote(*j), jobs))
    elif len(jobs) > 1:
        with ProcessPoolExecutor(max_workers=min(workers, len(jobs))) as ex:
            done = list(ex.map(_worker, jobs))
    else:
        done = [_worker(j) for j in jobs]
    by_sha = {r["sha256"]: r for r in done}

    cache = make_cache()
    results, seen = [], set()
    for name, sha in order:
        base = by_sha[sha]
        if sha in seen:                                       # duplicate inside this batch
            dup = dict(base, filename=name, cache_hit=True, status="duplicate_in_batch",
                       analyses_run=[], duration_ms=0.0)
            cache.touch_filename(sha, name, cache.get(sha) or {})
            cache.log_event(new_event(sha, name, True, "duplicate_in_batch", analyses, 0.0))
            results.append(dup)
        else:
            seen.add(sha)
            results.append(dict(base, filename=name))
    wall = (time.perf_counter() - t0) * 1000
    busy = sum(r["duration_ms"] for r in done)
    return {"files": results, "wall_ms": round(wall, 1), "sum_individual_ms": round(busy, 1),
            "unique_files": len(unique), "total_files": len(files),
            "cache_hits": sum(r["cache_hit"] for r in results)}
