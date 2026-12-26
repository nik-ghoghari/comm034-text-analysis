import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
os.environ["CACHE_BACKEND"] = "sqlite"
os.environ["WAREHOUSE_BACKEND"] = "sqlite"
import pytest

@pytest.fixture(autouse=True)
def tmp_db(monkeypatch):
    d = tempfile.mkdtemp()
    monkeypatch.setenv("LOCAL_DB_DIR", d)
    from textanalysis import config
    monkeypatch.setattr(config, "LOCAL_DB_DIR", d)
    return d
