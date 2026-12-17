
import json
import os
import re
import time
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaException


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
# MASTER - ESTRUCTURA PREPARADA
# ============================================================

def prepare_master(staging_key, execution_id):
    s3 = get_s3_client()

    master_folder = f"master/mst_random_users_{execution_id}"

    # Por ahora no cargamos datos en Master.
    # Este objeto permite visualizar la carpeta en RustFS.
    marker_key = f"{master_folder}/_PENDING.txt"

    content = (
        "Capa Master pendiente de implementación.\n"
        f"Execution ID: {execution_id}\n"
        f"Origen Staging: {staging_key}\n"
        "Formato futuro: Parquet\n"
    )

    s3.put_object(
        Bucket=RUSTFS_BUCKET,
        Key=marker_key,
        Body=content.encode("utf-8"),
        ContentType="text/plain",
    )

    print(f"Estructura Master preparada: {master_folder}")
