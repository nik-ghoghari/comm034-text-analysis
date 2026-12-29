import pytest
from textanalysis.cache import SqliteCache, sha256_bytes, FirestoreCache
from textanalysis.service import process_bytes, process_batch, parse_analyses

DATA = b"The cat sat. The dog barked. A bird sang."

def test_sha256_is_content_based():
    assert sha256_bytes(DATA) == sha256_bytes(bytes(DATA)) != sha256_bytes(DATA + b" ")

def test_second_submission_is_a_cache_hit(tmp_db):
    c = SqliteCache(tmp_db + "/c.sqlite")
    first = process_bytes(DATA, "a.txt", cache=c)
    second = process_bytes(DATA, "a.txt", cache=c)
    assert (first["cache_hit"], second["cache_hit"]) == (False, True)
    assert first["results"] == second["results"]

def test_identical_content_under_new_name_hits_and_records_name(tmp_db):
    c = SqliteCache(tmp_db + "/c.sqlite")
    process_bytes(DATA, "a.txt", cache=c)
    r = process_bytes(DATA, "renamed.txt", cache=c)
    assert r["cache_hit"] and r["status"] == "cached"
    assert set(c.get(r["sha256"])["filenames"]) == {"a.txt", "renamed.txt"}

def test_partial_hit_computes_only_missing_analyses(tmp_db):
    c = SqliteCache(tmp_db + "/c.sqlite")
    process_bytes(DATA, "a.txt", ["word_freq"], cache=c)
    r = process_bytes(DATA, "a.txt", ["word_freq", "start_words"], cache=c)
    assert r["status"] == "partial" and r["analyses_run"] == ["start_words"]
    assert set(c.get(r["sha256"])["analyses"]) == {"word_freq", "start_words"}

def test_selection_of_analyses_limits_output(tmp_db):
    c = SqliteCache(tmp_db + "/c.sqlite")
    r = process_bytes(DATA, "a.txt", "sentence_stats", cache=c)
    assert list(r["results"]) == ["sentence_stats"]

def test_parse_analyses_validation():
    assert parse_analyses("all") == parse_analyses(None)
    with pytest.raises(ValueError):
        parse_analyses("word_freq,bogus")

def test_batch_dedupes_identical_files_and_runs_in_parallel(tmp_db):
    files = [("a.txt", DATA), ("b.txt", DATA + b" More text here."), ("a_copy.txt", DATA)]
    out = process_batch(files)
    assert out["unique_files"] == 2 and out["total_files"] == 3
    assert [f["status"] for f in out["files"]] == ["analysed", "analysed", "duplicate_in_batch"]
    again = process_batch(files)
    assert all(f["cache_hit"] for f in again["files"])

# ---- exercise the real FirestoreCache class against an in-memory fake client
class _Snap:
    def __init__(s, d): s._d = d; s.exists = d is not None
    def to_dict(s): return s._d
class _Doc:
    def __init__(s, store, id): s.store, s.id = store, id
    def get(s): return _Snap(s.store.get(s.id))
    def set(s, data, merge=False):
        cur = s.store.setdefault(s.id, {}) if merge else {}
        for k, v in data.items():
            if type(v).__name__ == "ArrayUnion":           # ArrayUnion sentinel
                cur[k] = list(dict.fromkeys(cur.get(k, []) + list(v.values)))
            elif isinstance(v, dict) and isinstance(cur.get(k), dict):
                cur[k].update(v)
            else:
                cur[k] = v
        s.store[s.id] = cur
class _Col:
    def __init__(s, store): s.store = store
    def document(s, id): return _Doc(s.store, id)
class _FakeDB:
    def __init__(s): s.cols = {}
    def collection(s, n): return _Col(s.cols.setdefault(n, {}))

def test_firestore_cache_class_behaviour():
    db = _FakeDB()
    fc = FirestoreCache(client=db)
    r1 = process_bytes(DATA, "a.txt", cache=fc)
    r2 = process_bytes(DATA, "b.txt", cache=fc)
    assert (r1["cache_hit"], r2["cache_hit"]) == (False, True)
    doc = db.cols["analysis_cache"][r1["sha256"]]
    assert doc["filenames"] == ["a.txt", "b.txt"] and doc["first_filename"] == "a.txt"
    assert len(db.cols["analysis_events"]) == 2
