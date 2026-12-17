import sys
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow")
sys.path.insert(0, "/opt/airflow/scripts")

from kafka_to_mongo import ingest_kafka_to_mongo, read_mongo_to_raw
from randomuser_lake import (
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
    description="ETL secuencial Kafka -> MongoDB -> RustFS Medallion -> PostgreSQL",
    schedule="*/10 * * * *",
    start_date=pendulum.datetime(
        2026, 12, 17,
        tz="America/Argentina/Buenos_Aires"
    ),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["randomuser", "kafka", "mongodb", "rustfs", "postgres", "etl"],
) as dag:

    mongo_task = PythonOperator(
        task_id="consume_kafka_to_mongo",
        python_callable=ingest_kafka_to_mongo,
        op_kwargs={
            "execution_id": "{{ ts_nodash }}",
            "mongo_db": "datalake_raw",
            "mongo_collection": "raw_random_users",
        },
    )

    raw_task = PythonOperator(
        task_id="extract_mongo_to_raw",
        python_callable=read_mongo_to_raw,
        op_kwargs={
            "execution_id": "{{ ts_nodash }}",
            "mongo_db": "datalake_raw",
            "mongo_collection": "raw_random_users",
        },
    )

    staging_task = PythonOperator(
        task_id="transform_raw_to_staging",
        python_callable=load_staging,
        op_kwargs={
            "raw_key": "{{ ti.xcom_pull(task_ids='extract_mongo_to_raw') }}",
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

    (
        mongo_task
        >> raw_task
        >> staging_task
        >> master_task
        >> postgres_task
    )