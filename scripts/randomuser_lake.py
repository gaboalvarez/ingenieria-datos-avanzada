
import json
import os
import re
import time
from datetime import datetime, timezone, date

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaException

import io
import pyarrow as pa
import pyarrow.parquet as pq
import psycopg2

from psycopg2.extras import execute_values


# ============================================================
# CONFIGURACION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "randomusers")
KAFKA_GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID", "randomusers-rustfs-v1"
)

RUSTFS_ENDPOINT_URL = os.getenv(
    "RUSTFS_ENDPOINT_URL", "http://rustfs-server:9000"
)
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY")
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY")
RUSTFS_BUCKET = os.getenv("RUSTFS_BUCKET", "datalake")

AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

# Tiempo máximo esperando mensajes y tiempo de inactividad
MAX_WAIT_SECONDS = 30
IDLE_TIMEOUT_SECONDS = 5


# ============================================================
# CLIENTE RUSTFS
# ============================================================

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=RUSTFS_ENDPOINT_URL,
        aws_access_key_id=RUSTFS_ACCESS_KEY,
        aws_secret_access_key=RUSTFS_SECRET_KEY,
        region_name=AWS_REGION,
    )


def ensure_bucket(s3):
    try:
        s3.head_bucket(Bucket=RUSTFS_BUCKET)
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get(
            "HTTPStatusCode"
        )
        code = error.response.get("Error", {}).get("Code")

        if status == 404 or code in ("404", "NoSuchBucket"):
            s3.create_bucket(Bucket=RUSTFS_BUCKET)
        else:
            raise


def upload_json(s3, key, data):
    body = json.dumps(
        data,
        ensure_ascii=False,
        indent=2,
        default=str,
    )

    s3.put_object(
        Bucket=RUSTFS_BUCKET,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/json",
    )

    print(f"Archivo guardado en RustFS: s3://{RUSTFS_BUCKET}/{key}")


# ============================================================
# RAW - CONSUMO DE KAFKA
# ============================================================

def consume_kafka_messages():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        # auto.offset.store queda habilitado por defecto.
    })

    messages = []
    started_at = time.monotonic()
    last_message_at = None

    try:
        consumer.subscribe([KAFKA_TOPIC])

        print(f"Consumiendo mensajes del topic: {KAFKA_TOPIC}")

        while True:
            now = time.monotonic()

            if now - started_at >= MAX_WAIT_SECONDS:
                break

            if (
                messages
                and last_message_at is not None
                and now - last_message_at >= IDLE_TIMEOUT_SECONDS
            ):
                break

            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                raise KafkaException(msg.error())

            user = json.loads(msg.value().decode("utf-8"))
            messages.append(user)
            last_message_at = time.monotonic()

        if not messages:
            raise RuntimeError(
                "No se encontraron mensajes en Kafka. "
                "Verificá que el productor haya publicado datos."
            )

        print(f"Mensajes recibidos: {len(messages)}")

        return consumer, messages

    except Exception:
        consumer.close()
        raise


def extract_kafka_to_raw(execution_id):
    s3 = get_s3_client()
    ensure_bucket(s3)

    consumer, users = consume_kafka_messages()

    raw_folder = f"raw/raw_random_users_{execution_id}"
    raw_key = f"{raw_folder}/random_users.json"

    try:
        # Primero persistimos los datos en Raw.
        upload_json(s3, raw_key, users)

        # Solo después de guardar correctamente confirmamos offsets.
        consumer.commit(asynchronous=False)

        print("Offsets de Kafka confirmados correctamente.")

    finally:
        consumer.close()

    return raw_key


# ============================================================
# STAGING - TRANSFORMACION
# ============================================================

def normalize_value(value):
    if isinstance(value, str):
        return " ".join(value.strip().split())

    return value


def transform_user(user, execution_id, ingestion_timestamp):
    transformed = {
        key: normalize_value(value)
        for key, value in user.items()
    }

    first_name = transformed.get("first_name", "")
    last_name = transformed.get("last_name", "")

    transformed["full_name"] = (
        f"{first_name} {last_name}".strip()
    )

    if transformed.get("email"):
        transformed["email"] = transformed["email"].lower()

    transformed["source_system"] = "randomuser_api"
    transformed["ingestion_id"] = execution_id
    transformed["ingestion_timestamp"] = ingestion_timestamp
    transformed["ingestion_date"] = ingestion_timestamp[:10]

    return transformed


def load_staging(raw_key, execution_id):
    s3 = get_s3_client()

    response = s3.get_object(
        Bucket=RUSTFS_BUCKET,
        Key=raw_key,
    )

    raw_users = json.loads(
        response["Body"].read().decode("utf-8")
    )

    ingestion_timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    staging_users = [
        transform_user(
            user,
            execution_id,
            ingestion_timestamp,
        )
        for user in raw_users
    ]

    staging_folder = f"staging/stg_random_users_{execution_id}"
    staging_key = f"{staging_folder}/random_users.json"

    upload_json(s3, staging_key, staging_users)

    print(
        f"Registros transformados y guardados: "
        f"{len(staging_users)}"
    )

    return staging_key


# ============================================================
# CONFIGURACION POSTGRESQL Y MASTER PARQUET
# ============================================================

PG_HOST = os.getenv("PG_HOST", "databasesql")
PG_PORT = 5432
PG_DB = os.getenv("PG_DB")
PG_USER = os.getenv("PG_USER")
PG_PASSWORD = os.getenv("PG_PASSWORD")

MAX_RECORDS_PER_PARQUET = 1000


def get_postgres_connection():
    """Crea una conexión a PostgreSQL."""

    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def parse_date(value):
    """Convierte un valor a date."""

    if not value:
        return None

    if isinstance(value, date):
        return value

    return date.fromisoformat(str(value)[:10])


def parse_timestamp(value):
    """Convierte un ISO timestamp a datetime."""

    if not value:
        return None

    if isinstance(value, datetime):
        return value

    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


# ============================================================
# STAGING -> MASTER (PARQUET)
# ============================================================

def create_master_parquet(staging_key, execution_id):
    """
    Lee el JSON de Staging, divide los registros en bloques
    de hasta 1.000 y genera archivos Parquet en RustFS.
    """

    s3 = get_s3_client()

    # Leer Staging
    response = s3.get_object(
        Bucket=RUSTFS_BUCKET,
        Key=staging_key,
    )

    records = json.loads(response["Body"].read().decode("utf-8"))

    if not records:
        raise RuntimeError("Staging no contiene registros.")

    # Carpeta Master de esta ejecución
    master_prefix = (
        f"master/mst_random_users_{execution_id}/"
    )

    total_records = len(records)
    total_files = 0

    # Dividir registros en bloques de 1.000
    for start in range(0, total_records, MAX_RECORDS_PER_PARQUET):

        chunk = records[
            start:start + MAX_RECORDS_PER_PARQUET
        ]

        table = pa.Table.from_pylist(chunk)

        parquet_buffer = io.BytesIO()

        pq.write_table(
            table,
            parquet_buffer,
            compression="snappy",
        )

        parquet_buffer.seek(0)

        file_number = total_files + 1

        parquet_key = (
            f"{master_prefix}part-{file_number:05d}.parquet"
        )

        s3.put_object(
            Bucket=RUSTFS_BUCKET,
            Key=parquet_key,
            Body=parquet_buffer.getvalue(),
            ContentType="application/octet-stream",
        )

        total_files += 1

        print(
            f"Parquet generado: {parquet_key} "
            f"({len(chunk)} registros)"
        )

    # Crear marcador de finalización
    s3.put_object(
        Bucket=RUSTFS_BUCKET,
        Key=f"{master_prefix}_SUCCESS",
        Body=b"",
    )

    print(
        f"Master generado: {total_records} registros, "
        f"{total_files} archivos Parquet."
    )

    return master_prefix


# ============================================================
# MASTER PARQUET -> POSTGRESQL
# ============================================================

def load_master_to_postgres(master_prefix, execution_id):
    """
    Lee todos los Parquet de una ejecución desde RustFS
    y carga los registros en PostgreSQL.
    """

    s3 = get_s3_client()

    conn = get_postgres_connection()

    total_records = 0

    try:
        # Registrar el inicio de la ejecución.
        with conn.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO etl.ejecuciones (
                    ingestion_id,
                    proceso,
                    origen,
                    estado,
                    cantidad_registros,
                    fecha_inicio,
                    observaciones
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s,
                    0,
                    NOW(),
                    %s
                )
                ON CONFLICT (ingestion_id)
                DO UPDATE SET
                    estado = EXCLUDED.estado,
                    cantidad_registros = 0,
                    fecha_inicio = NOW(),
                    fecha_fin = NULL,
                    observaciones = EXCLUDED.observaciones;
                """,
                (
                    execution_id,
                    "randomuser_kafka_to_rustfs",
                    "RustFS - Master Parquet",
                    "EN_PROCESO",
                    f"Prefijo: {master_prefix}",
                ),
            )

        conn.commit()

        # Buscar todos los archivos Parquet.
        paginator = s3.get_paginator("list_objects_v2")

        parquet_keys = []

        for page in paginator.paginate(
            Bucket=RUSTFS_BUCKET,
            Prefix=master_prefix,
        ):
            for item in page.get("Contents", []):

                key = item["Key"]

                if key.endswith(".parquet"):
                    parquet_keys.append(key)

        parquet_keys.sort()

        if not parquet_keys:
            raise RuntimeError(
                f"No se encontraron Parquet en {master_prefix}"
            )

        # Columnas que se insertarán en PostgreSQL.
        columns = [
            "ingestion_id",
            "gender",
            "first_name",
            "last_name",
            "full_name",
            "email",
            "country",
            "city",
            "postcode",
            "dob_date",
            "dob_age",
            "phone",
            "nationality",
            "picture",
            "source_system",
            "ingestion_timestamp",
            "ingestion_date",
        ]

        insert_sql = """
            INSERT INTO master.random_users (
                ingestion_id,
                gender,
                first_name,
                last_name,
                full_name,
                email,
                country,
                city,
                postcode,
                dob_date,
                dob_age,
                phone,
                nationality,
                picture,
                source_system,
                ingestion_timestamp,
                ingestion_date
            )
            VALUES %s;
        """

        # Leer cada Parquet y cargar sus registros.
        with conn.cursor() as cursor:

            # Eliminar registros de una ejecución anterior,
            # en caso de que Airflow esté reintentando la tarea.
            cursor.execute(
                """
                DELETE FROM master.random_users
                WHERE ingestion_id = %s;
                """,
                (execution_id,),
            )

            print(
                f"Registros anteriores eliminados: {cursor.rowcount}"
            )

            for parquet_key in parquet_keys:

                response = s3.get_object(
                    Bucket=RUSTFS_BUCKET,
                    Key=parquet_key,
                )

                parquet_bytes = io.BytesIO(
                    response["Body"].read()
                )

                table = pq.read_table(parquet_bytes)

                records = table.to_pylist()

                values = []

                for record in records:

                    values.append((
                        execution_id,
                        record.get("gender"),
                        record.get("first_name"),
                        record.get("last_name"),
                        record.get("full_name"),
                        record.get("email"),
                        record.get("country"),
                        record.get("city"),
                        str(record.get("postcode"))
                        if record.get("postcode") is not None
                        else None,
                        parse_date(record.get("dob_date")),
                        record.get("dob_age"),
                        record.get("phone"),
                        record.get("nationality"),
                        record.get("picture"),
                        record.get("source_system"),
                        parse_timestamp(
                            record.get("ingestion_timestamp")
                        ),
                        parse_date(record.get("ingestion_date")),
                    ))

                if values:
                    execute_values(
                        cursor,
                        insert_sql,
                        values,
                        page_size=500,
                    )

                    total_records += len(values)

                print(
                    f"Procesado {parquet_key}: "
                    f"{len(values)} registros."
                )

            # Actualizar estado de la ejecución.
            cursor.execute(
                """
                UPDATE etl.ejecuciones
                SET
                    estado = 'COMPLETADO',
                    cantidad_registros = %s,
                    fecha_fin = NOW()
                WHERE ingestion_id = %s;
                """,
                (total_records, execution_id),
            )

        conn.commit()

        print(
            f"PostgreSQL: {total_records} registros cargados "
            f"para la ejecución {execution_id}."
        )

        return total_records

    except Exception as error:

        conn.rollback()

        # Registrar el error en una transacción independiente.
        with conn.cursor() as cursor:

            cursor.execute(
                """
                UPDATE etl.ejecuciones
                SET
                    estado = 'ERROR',
                    fecha_fin = NOW(),
                    observaciones = %s
                WHERE ingestion_id = %s;
                """,
                (str(error)[:4000], execution_id),
            )

        conn.commit()

        raise

    finally:
        conn.close()