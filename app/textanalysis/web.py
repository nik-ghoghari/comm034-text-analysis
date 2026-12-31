"""A3 + A5 - Flask web application.

  GET  /             upload form (multi-file, choose analyses)
  POST /analyse      parallel analysis of all uploaded files
  GET  /report       statistics read live from the data warehouse (A5)
  POST /pipeline/run manual trigger of the Firestore -> BigQuery pipeline (A5)
  GET  /healthz
"""
from __future__ import annotations

import json

from flask import Flask, flash, redirect, render_template, request, url_for

from . import config
from .analysis import ALL_ANALYSES
from .service import parse_analyses, process_batch

app = Flask(__name__)
app.secret_key = "comm034-demo"          # only used for flash messages
app.config["MAX_CONTENT_LENGTH"] = 30 * 1024 * 1024   # Cloud Functions gen2 request limit is 32 MB

LABELS = {"word_freq": "Top-50 word frequencies", "start_words": "Top-30 sentence-start words",
          "sentence_stats": "Sentence-length statistics"}


def _remote_runner():
    """Return a callable that sends one file to the analyser Cloud Function (fan-out)."""
    if not config.ANALYSER_URL:
        return None
    import requests
    import google.auth.transport.requests
    import google.oauth2.id_token

    def call(data: bytes, filename: str, analyses):
        tok = google.oauth2.id_token.fetch_id_token(google.auth.transport.requests.Request(), config.ANALYSER_URL)
        r = requests.post(config.ANALYSER_URL, params={"analyses": ",".join(analyses)},
                          files={"file": (filename, data)}, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
        r.raise_for_status()
        return r.json()
    return call


@app.get("/")
def index():
    return render_template("index.html", analyses=ALL_ANALYSES, labels=LABELS)


@app.post("/analyse")
def analyse():
    uploads = [f for f in request.files.getlist("files") if f and f.filename]
    if not uploads:
        flash("Choose at least one .txt file.")
        return redirect(url_for("index"))
    try:
        chosen = parse_analyses(request.form.getlist("analyses") or "all")
    except ValueError as e:
        flash(str(e))
        return redirect(url_for("index"))
    files = [(f.filename, f.read()) for f in uploads]
    batch = process_batch(files, chosen, remote=_remote_runner())
    return render_template("results.html", batch=batch, chosen=chosen, labels=LABELS)


@app.get("/report")
def report():
    from .warehouse import make_warehouse
    try:
        stats = make_warehouse().stats()
        error = None
    except Exception as e:                       # e.g. dataset empty / not yet created
        stats, error = None, str(e)
    backend = "BigQuery" if config.WAREHOUSE_BACKEND == "bigquery" else "SQLite (local stand-in for BigQuery)"
    return render_template("report.html", s=stats, error=error, backend=backend)


@app.post("/pipeline/run")
def run_pipeline_now():
    """Manual trigger: call the pipeline function (cloud) or run it in-process (local)."""
    if config.PIPELINE_URL:
        import requests
        import google.auth.transport.requests
        import google.oauth2.id_token
        tok = google.oauth2.id_token.fetch_id_token(google.auth.transport.requests.Request(), config.PIPELINE_URL)
        r = requests.post(config.PIPELINE_URL, json={"trigger": "manual"}, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
        run = r.json()
    else:
        from .cache import make_cache
        from .pipeline import run_pipeline
        from .warehouse import make_warehouse
        run = run_pipeline(make_cache(), make_warehouse(), trigger="manual")
    flash(f"Pipeline run {run['run_id']} ({run['status']}): {run['files_loaded']} file(s), {run['events_loaded']} event(s) loaded.")
    return redirect(url_for("report"))


@app.get("/healthz")
def healthz():
    return {"status": "ok"}
