
import sys

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Ruta donde se encuentra el productor
sys.path.insert(0, "/opt/airflow/scripts")

from randomuser_producer import run_producer


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2)
}


with DAG(
    dag_id="randomuser_to_kafka",
    default_args=default_args,
    description="Consume RandomUser API y publica datos en Kafka",
    start_date=datetime(2026, 12, 17),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["ETL", "Kafka", "API"]
) as dag:

    extract_and_load = PythonOperator(
        task_id="extract_transform_load",
        python_callable=run_producer,
        op_kwargs={"quantity": 10}
    )

    extract_and_load
