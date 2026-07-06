import io, logging
from datetime import datetime, UTC
from google.cloud import bigquery, storage

PROJECT_ID = "databricks-project-501008"
BUCKET_NAME = f"{PROJECT_ID}-data-bucket"
GCS_LOG_FOLDER = "from-git/logs/"
DATASET = "raw_ventes"
SOURCE = "ventes"
TARGET = "ventes_silver"

sc = storage.Client()
bq = bigquery.Client(project=PROJECT_ID)

log_stream = io.StringIO()
logging.basicConfig(stream=log_stream, level=logging.INFO,
                    format="%(asctime)s - %(levelname)s - %(message)s")

def t(name):
    return f"`{PROJECT_ID}.{DATASET}.{name}`"

try:
    logging.info("Transformation silver...")

    bq.query(f"""
        CREATE OR REPLACE TABLE {t(TARGET)} AS
        SELECT DISTINCT
         * EXCEPT(
            client_first_name, client_last_name, email, gender,
            client_city, client_state, phone, model, product_type,
            channel, dealer_city, dealer_state,
            sales_first_name, sales_last_name
          ),
          TRIM(client_first_name) AS client_first_name,
          TRIM(client_last_name) AS client_last_name,
          TRIM(LOWER(email)) AS email,
          LOWER(TRIM(gender)) AS gender,
          TRIM(client_city) AS client_city,
          TRIM(client_state) AS client_state,
          COALESCE(NULLIF(TRIM(phone), 'NULL'), 'non_renseigne') AS phone,
          TRIM(model) AS model,
          TRIM(LOWER(product_type)) AS product_type,
          LOWER(TRIM(channel)) AS channel,
          TRIM(dealer_city) AS dealer_city,
          TRIM(dealer_state) AS dealer_state,
          TRIM(sales_first_name) AS sales_first_name,
          TRIM(sales_last_name) AS sales_last_name,
          CASE
            WHEN sales_amount >= 1000 THEN 'haut'
            WHEN sales_amount >= 500  THEN 'moyen'
            ELSE 'bas'
          END AS prix_categorie,
          EXTRACT(YEAR  FROM sales_transaction_date) AS annee_vente,
          EXTRACT(MONTH FROM sales_transaction_date) AS mois_vente
        FROM {t(SOURCE)}
        WHERE customer_id IS NOT NULL
          AND product_id IS NOT NULL
          AND sales_amount IS NOT NULL
    """).result()

    table = bq.get_table(f"{PROJECT_ID}.{DATASET}.{TARGET}")
    logging.info(f"{TARGET}: {table.num_rows} lignes, {len(table.schema)} colonnes")

except Exception as e:
    logging.error(f"Erreur: {e}")
    raise
finally:
    log_file = f"{GCS_LOG_FOLDER}silver_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}.log"
    sc.bucket(BUCKET_NAME).blob(log_file).upload_from_string(log_stream.getvalue())
    print(f"Log: {log_file}")
