import os, io, time, logging, requests
from datetime import datetime, UTC
from google.cloud import storage

PROJECT_ID = "databricks-project-501008"
BUCKET_NAME = f"{PROJECT_ID}-data-bucket"
GCS_FOLDER = "dataset/ventes/"
GCS_LOG_FOLDER = "from-git/logs/"

DATABRICKS_HOST = "https://dbc-1efa9163-4d79.cloud.databricks.com"
DATABRICKS_TOKEN = "dapie75e373fe3fff582ce6a814b79327ef3"
VOLUME_PATH = "/Volumes/workspace/default/ventesdata"

CSV_FILES = [
    "clients.csv",
    "ventes.csv",
    "produits.csv",
    "commerciaux.csv",
    "concessionnaires.csv",
    "emails.csv"
]

storage_client = storage.Client()

log_stream = io.StringIO()
logging.basicConfig(stream=log_stream, level=logging.INFO,
                    format="%(asctime)s - %(levelname)s - %(message)s")

def upload_log_to_gcs():
    log_filename = f"{GCS_LOG_FOLDER}upload_log_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}.log"
    bucket = storage_client.bucket(BUCKET_NAME)
    bucket.blob(log_filename).upload_from_string(log_stream.getvalue())
    print(f"Log envoyé : {log_filename}")

try:
    for file_name in CSV_FILES:
        gcs_path = f"{GCS_FOLDER}{file_name}"
        if storage_client.bucket(BUCKET_NAME).blob(gcs_path).exists():
            logging.info(f"{file_name} déjà dans GCS")
            continue

        url = f"{DATABRICKS_HOST}/api/2.0/fs/files{VOLUME_PATH}/{file_name}"
        headers = {"Authorization": f"Bearer {DATABRICKS_TOKEN}"}

        logging.info(f"Lecture de {file_name} depuis Databricks...")
        resp = requests.get(url, headers=headers)

        if resp.status_code == 200:
            storage_client.bucket(BUCKET_NAME).blob(gcs_path).upload_from_string(resp.text)
            logging.info(f"Succès : {file_name} envoyé vers GCS !")
        else:
            logging.error(f"Erreur {file_name} : {resp.status_code} {resp.text}")

        time.sleep(1)

    logging.info("Terminé !")
finally:
    upload_log_to_gcs()
