import sys
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow/scripts")

from randomuser_lake import (
    extract_kafka_to_raw,
    load_staging,
    create_master_parquet,
    load_master_to_postgres,
)

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="randomuser_kafka_to_rustfs",
    description="ETL Kafka -> RustFS Medallion -> PostgreSQL",
    schedule="*/10 * * * *",
    start_date=pendulum.datetime(
        2026, 12, 17,
        tz="America/Argentina/Buenos_Aires"
    ),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["randomuser", "kafka", "rustfs", "postgres", "etl"],
) as dag:

    raw_task = PythonOperator(
        task_id="extract_kafka_to_raw",
        python_callable=extract_kafka_to_raw,
        op_kwargs={
            "execution_id": "{{ ts_nodash }}"
        },
    )

    staging_task = PythonOperator(
        task_id="transform_raw_to_staging",
        python_callable=load_staging,
        op_kwargs={
            "raw_key": "{{ ti.xcom_pull(task_ids='extract_kafka_to_raw') }}",
            "execution_id": "{{ ts_nodash }}",
        },
    )

    master_task = PythonOperator(
        task_id="create_master_parquet",
        python_callable=create_master_parquet,
        op_kwargs={
            "staging_key": "{{ ti.xcom_pull(task_ids='transform_raw_to_staging') }}",
            "execution_id": "{{ ts_nodash }}",
        },
    )

    postgres_task = PythonOperator(
        task_id="load_master_to_postgres",
        python_callable=load_master_to_postgres,
        op_kwargs={
            "master_prefix": "{{ ti.xcom_pull(task_ids='create_master_parquet') }}",
            "execution_id": "{{ ts_nodash }}",
        },
    )

    raw_task >> staging_task >> master_task >> postgres_task