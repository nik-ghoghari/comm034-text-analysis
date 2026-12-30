"""Cloud Functions (2nd gen) entry points - one source archive, four functions.

    analyse_http   HTTP   A2  POST/GET  ?analyses=word_freq,start_words  (file upload, raw body or gs:// URI)
    analyse_gcs    Event  A2  Cloud Storage 'object finalized' trigger; analyses chosen by object metadata
    pipeline_http  HTTP   A5  Cloud Scheduler (OIDC) and manual trigger
    web            HTTP   A3  the Flask application (WSGI request passed straight through)
"""
import json
import functions_framework

from textanalysis import config
from textanalysis.cache import make_cache
from textanalysis.service import parse_analyses, process_bytes


def _json(payload, status=200):
    return (json.dumps(payload), status, {"Content-Type": "application/json"})


@functions_framework.http
def analyse_http(request):
    """Examples
         curl -X POST -F file=@book.txt "$URL?analyses=word_freq,sentence_stats" -H "Authorization: Bearer $(gcloud auth print-identity-token)"
         curl "$URL?gcs_uri=gs://bucket/book.txt&analyses=all"
    """
    try:
        body = request.get_json(silent=True) or {}
        analyses = parse_analyses(request.args.get("analyses") or body.get("analyses"))
        if "file" in request.files:                                   # multipart upload
            f = request.files["file"]
            data, name = f.read(), f.filename or "upload.txt"
        elif request.args.get("gcs_uri") or body.get("gcs_uri"):      # object already in Cloud Storage
            from google.cloud import storage
            uri = request.args.get("gcs_uri") or body["gcs_uri"]
            bucket, _, blob = uri.removeprefix("gs://").partition("/")
            data, name = storage.Client().bucket(bucket).blob(blob).download_as_bytes(), blob.rsplit("/", 1)[-1]
        elif request.data:                                            # raw body
            data, name = request.data, request.args.get("filename", "upload.txt")
        else:
            return _json({"error": "send a 'file' field, a raw body or gcs_uri"}, 400)
        return _json(process_bytes(data, name, analyses, make_cache()))
    except ValueError as e:
        return _json({"error": str(e)}, 400)


@functions_framework.cloud_event
def analyse_gcs(cloud_event):
    """Fires when a file lands in the uploads bucket.

    The user picks analyses by setting custom metadata on the object:
        gcloud storage cp book.txt gs://BUCKET/ --custom-metadata=analyses=word_freq,start_words
    Missing metadata means 'all'. The JSON result is written to the results bucket.
    """
    from google.cloud import storage
    d = cloud_event.data
    client = storage.Client()
    blob = client.bucket(d["bucket"]).get_blob(d["name"])
    analyses = parse_analyses((blob.metadata or {}).get("analyses"))
    result = process_bytes(blob.download_as_bytes(), d["name"], analyses, make_cache())
    if config.RESULTS_BUCKET:
        client.bucket(config.RESULTS_BUCKET).blob(f"{d['name']}.json").upload_from_string(
            json.dumps(result), content_type="application/json")
    print(json.dumps({"file": d["name"], "status": result["status"], "ms": result["duration_ms"]}))


@functions_framework.http
def pipeline_http(request):
    from textanalysis.pipeline import run_pipeline
    from textanalysis.warehouse import make_warehouse
    body = request.get_json(silent=True) or {}
    trigger = body.get("trigger") or request.args.get("trigger", "manual")
    run = run_pipeline(make_cache(), make_warehouse(), trigger=trigger,
                       full_reload=str(request.args.get("full", "")).lower() in ("1", "true"))
    return _json(run, 200 if run["status"] == "success" else 500)


@functions_framework.http
def web(request):
    from textanalysis.web import app
    with app.request_context(request.environ):
        return app.full_dispatch_request()
