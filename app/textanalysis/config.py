"""Runtime configuration read from environment variables (set by Terraform)."""
import os

PROJECT = os.environ.get("GCP_PROJECT") or os.environ.get("GOOGLE_CLOUD_PROJECT", "")
CACHE_BACKEND = os.environ.get("CACHE_BACKEND", "firestore")      # firestore | sqlite
WAREHOUSE_BACKEND = os.environ.get("WAREHOUSE_BACKEND", "bigquery")  # bigquery | sqlite
BQ_DATASET = os.environ.get("BQ_DATASET", "text_analysis")
LOCAL_DB_DIR = os.environ.get("LOCAL_DB_DIR", ".localdata")
RESULTS_BUCKET = os.environ.get("RESULTS_BUCKET", "")
ANALYSER_URL = os.environ.get("ANALYSER_URL", "")   # empty -> run analysis in-process
PIPELINE_URL = os.environ.get("PIPELINE_URL", "")
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "8"))
