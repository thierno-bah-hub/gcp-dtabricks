from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'tzaka_data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 7, 1),
    'retry_delay': timedelta(minutes=5),
}

GCS_BUCKET = "databricks-project-501008-data-bucket"
SCRIPTS_PATH = f"gs://{GCS_BUCKET}/from-git"

def should_run(**context):
    dag_run = context.get("dag_run")
    if dag_run and dag_run.run_type == "manual":
        return True
    execution_date = context["logical_date"]
    return (execution_date + timedelta(days=7)).month != execution_date.month

with DAG(
    dag_id="elt_pipeline_ventes",
    default_args=default_args,
    schedule="0 23 * * 5",
    catchup=False,
    description="Databricks Volume → GCS → BigQuery → Silver",
    tags=["ventes", "bigquery", "elt"],
) as dag:

    check_condition = ShortCircuitOperator(
        task_id="check_last_friday",
        python_callable=should_run,
    )

    download_from_databricks = BashOperator(
        task_id="download_from_databricks",
        bash_command=f"""
        gsutil cp {SCRIPTS_PATH}/download_data_ventes.py /tmp/download_data_ventes.py &&
        python3 /tmp/download_data_ventes.py
        """,
    )

    load_to_bigquery = BashOperator(
        task_id="load_to_bigquery",
        bash_command=f"""
        gsutil cp {SCRIPTS_PATH}/load_raw_ventes_data.py /tmp/load_raw_ventes_data.py &&
        python3 /tmp/load_raw_ventes_data.py
        """,
    )

    transform_silver = BashOperator(
        task_id="transform_silver",
        bash_command=f"""
        gsutil cp {SCRIPTS_PATH}/transform_ventes_data.py /tmp/transform_ventes_data.py &&
        python3 /tmp/transform_ventes_data.py
        """,
    )

    check_condition >> download_from_databricks >> load_to_bigquery >> transform_silver
