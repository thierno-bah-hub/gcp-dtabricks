import io, logging
from datetime import datetime, UTC
from google.cloud import bigquery, storage

PROJECT_ID = "databricks-project-501008"
BUCKET_NAME = f"{PROJECT_ID}-data-bucket"
GCS_FOLDER = "dataset/ventes/"
GCS_LOG_FOLDER = "from-git/logs/"
DATASET = "raw_ventes"

CSV_FILES = ["clients.csv", "ventes.csv", "produits.csv",
             "commerciaux.csv", "concessionnaires.csv", "emails.csv"]

KEEP = {
    "clients": [
        ("customer_id","customer_id"), ("first_name","client_first_name"),
        ("last_name","client_last_name"), ("email","email"),
        ("gender","gender"), ("city","client_city"),
        ("state","client_state"), ("phone","phone"),
    ],
    "ventes": [
        ("customer_id","customer_id"), ("product_id","product_id"),
        ("sales_transaction_date","sales_transaction_date"),
        ("sales_amount","sales_amount"), ("channel","channel"),
        ("dealership_id","dealership_id"),
    ],
    "produits": [
        ("product_id","product_id"), ("model","model"),
        ("year","year"), ("product_type","product_type"),
        ("base_msrp","base_msrp"),
    ],
    "concessionnaires": [
        ("dealership_id","dealership_id"), ("city","dealer_city"),
        ("state","dealer_state"), ("date_opened","date_opened"),
    ],
    "emails": [
        ("email_id","email_id"), ("customer_id","customer_id"),
        ("opened","opened"), ("clicked","clicked"),
        ("bounced","bounced"), ("sent_date","sent_date"),
    ],
    "commerciaux": [
        ("salesperson_id","salesperson_id"), ("dealership_id","dealership_id"),
        ("first_name","sales_first_name"), ("last_name","sales_last_name"),
        ("hire_date","hire_date"),
    ],
}

JOIN_KEY = {
    "clients": "customer_id", "produits": "product_id",
    "concessionnaires": "dealership_id", "emails": "customer_id",
    "commerciaux": "dealership_id",
}

sc = storage.Client()
bq = bigquery.Client(project=PROJECT_ID)

log_stream = io.StringIO()
logging.basicConfig(stream=log_stream, level=logging.INFO,
                    format="%(asctime)s - %(levelname)s - %(message)s")

def t(name):
    return f"`{PROJECT_ID}.{DATASET}.{name}`"

def ref(name):
    return f"{PROJECT_ID}.{DATASET}.{name}"

try:
    for csv_file in CSV_FILES:
        base = csv_file.replace(".csv", "")
        uri = f"gs://{BUCKET_NAME}/{GCS_FOLDER}{csv_file}"
        logging.info(f"Chargement {csv_file}")

        bq.delete_table(ref(f"stg_{base}"), not_found_ok=True)
        job = bq.load_table_from_uri(
            uri, ref(f"stg_{base}"),
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                skip_leading_rows=1, autodetect=True,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            ))
        job.result()
        logging.info(f"  => stg_{base}: {bq.get_table(ref(f'stg_{base}')).num_rows} lignes")

        cols = KEEP[base]
        select_parts = []
        for orig, final in cols:
            if orig == final:
                select_parts.append(orig)
            else:
                select_parts.append(f"{orig} AS {final}")

        bq.query(f"""
            CREATE OR REPLACE TABLE {t(f'{base}_ok')} AS
            SELECT {', '.join(select_parts)},
                   '{csv_file}' AS source
            FROM {t(f'stg_{base}')}
        """).result()
        logging.info(f"  => {base}_ok créée")

        bq.delete_table(ref(f"stg_{base}"), not_found_ok=True)

    logging.info("Fusion dans ventes...")

    ventes_cols = ",\n  ".join(f"ventes_ok.{c}" for c in
                               [f[1] for f in KEEP["ventes"]] + ["source"])

    other_parts = []
    for tn, jk in JOIN_KEY.items():
        for orig, final in KEEP[tn]:
            if final != jk:
                other_parts.append(f"{tn}_ok.{final}")

    joins = "\n".join(
    f"""
    LEFT JOIN {t(f'{tn}_ok')} AS {tn}_ok
    ON CAST(ventes_ok.{jk} AS STRING)
    = CAST({tn}_ok.{jk} AS STRING)
    """
        for tn, jk in JOIN_KEY.items()
    )

    bq.query(f"""
    CREATE OR REPLACE TABLE {t('ventes')} AS
    SELECT
        {ventes_cols}
        {',' if other_parts else ''}
        {', '.join(other_parts)}
    FROM {t('ventes_ok')} AS ventes_ok
    {joins}
    """).result()

    final = bq.get_table(ref('ventes'))
    logging.info(f"Table ventes: {final.num_rows} lignes, {len(final.schema)} colonnes")

    for base in KEEP:
        bq.delete_table(ref(f"{base}_ok"), not_found_ok=True)

except Exception as e:
    logging.error(f"Erreur: {e}")
    raise
finally:
    log_file = f"{GCS_LOG_FOLDER}bq_load_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}.log"
    sc.bucket(BUCKET_NAME).blob(log_file).upload_from_string(log_stream.getvalue())
    print(f"Log: {log_file}")
