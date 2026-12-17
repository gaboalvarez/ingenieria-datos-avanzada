import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaException
from pymongo import MongoClient


def get_mongo_collection(
    *,
    host: Optional[str] = None,
    port: Optional[int] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    db_name: Optional[str] = None,
    collection_name: Optional[str] = None,
    auth_source: str = "admin",
):
    mongo_host = host or os.getenv("MONGO_HOST", "mongodb")
    mongo_port = int(port or os.getenv("MONGO_PORT", "27017"))
    mongo_user = user or os.getenv("MONGO_USER")
    mongo_password = password or os.getenv("MONGO_PASSWORD")
    mongo_db = db_name or os.getenv("MONGO_DB", "datalake_raw")
    mongo_collection = collection_name or os.getenv(
        "MONGO_COLLECTION", "raw_random_users"
    )

    if mongo_user and mongo_password:
        uri = (
            f"mongodb://{mongo_user}:{mongo_password}"
            f"@{mongo_host}:{mongo_port}/?authSource={auth_source}"
        )
    else:
        uri = f"mongodb://{mongo_host}:{mongo_port}/"

    client = MongoClient(uri)
    return client, client[mongo_db][mongo_collection]


def _get_s3_client(
    *,
    endpoint_url: Optional[str] = None,
    access_key: Optional[str] = None,
    secret_key: Optional[str] = None,
    region_name: Optional[str] = None,
):
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url
        or os.getenv("RUSTFS_ENDPOINT_URL", "http://rustfs-server:9000"),
        aws_access_key_id=access_key or os.getenv("RUSTFS_ACCESS_KEY"),
        aws_secret_access_key=secret_key or os.getenv("RUSTFS_SECRET_KEY"),
        region_name=region_name or os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )


def _ensure_bucket(s3_client, bucket: str) -> None:
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get(
            "HTTPStatusCode"
        )
        code = error.response.get("Error", {}).get("Code")
        if status == 404 or code in ("404", "NoSuchBucket"):
            s3_client.create_bucket(Bucket=bucket)
        else:
            raise


def _consume_messages_from_kafka(
    *,
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    max_wait_seconds: int = 30,
    idle_timeout_seconds: int = 5,
    auto_offset_reset: str = "earliest",
):
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": False,
        }
    )

    messages: List[Dict[str, Any]] = []
    started_at = time.monotonic()
    last_message_at: Optional[float] = None

    try:
        consumer.subscribe([topic])
        print(f"[Mongo] Consumiendo mensajes del topic: {topic} (group={group_id})")

        while True:
            now = time.monotonic()

            if now - started_at >= max_wait_seconds:
                break

            if (
                messages
                and last_message_at is not None
                and now - last_message_at >= idle_timeout_seconds
            ):
                break

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                raise KafkaException(msg.error())

            payload = json.loads(msg.value().decode("utf-8"))
            messages.append(payload)
            last_message_at = time.monotonic()

        return consumer, messages
    except Exception:
        consumer.close()
        raise


def ingest_kafka_to_mongo(
    execution_id: str,
    *,
    kafka_bootstrap_servers: Optional[str] = None,
    kafka_topic: Optional[str] = None,
    kafka_group_id: Optional[str] = None,
    max_wait_seconds: int = 30,
    idle_timeout_seconds: int = 5,
    mongo_host: Optional[str] = None,
    mongo_port: Optional[int] = None,
    mongo_user: Optional[str] = None,
    mongo_password: Optional[str] = None,
    mongo_db: Optional[str] = None,
    mongo_collection: Optional[str] = None,
    source_system: str = "randomuser_api",
    replace_execution_id: bool = True,
) -> int:
    bootstrap = kafka_bootstrap_servers or os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
    )
    topic = kafka_topic or os.getenv("KAFKA_TOPIC", "randomusers")
    group_id = kafka_group_id or os.getenv(
        "KAFKA_GROUP_ID", "randomusers-rustfs-v1"
    )

    consumer, raw_messages = _consume_messages_from_kafka(
        bootstrap_servers=bootstrap,
        topic=topic,
        group_id=group_id,
        max_wait_seconds=max_wait_seconds,
        idle_timeout_seconds=idle_timeout_seconds,
    )

    mongo_client = None
    try:
        if not raw_messages:
            raise RuntimeError(
                "[Mongo] No se encontraron mensajes en Kafka. "
                "Verificá que el productor haya publicado datos."
            )

        ingestion_ts = datetime.now(timezone.utc).isoformat()
        ingestion_date = ingestion_ts[:10]

        docs: List[Dict[str, Any]] = []
        for item in raw_messages:
            doc = dict(item)
            doc["execution_id"] = execution_id
            doc["source_system"] = source_system
            doc["ingestion_timestamp"] = ingestion_ts
            doc["ingestion_date"] = ingestion_date
            docs.append(doc)

        mongo_client, collection = get_mongo_collection(
            host=mongo_host,
            port=mongo_port,
            user=mongo_user,
            password=mongo_password,
            db_name=mongo_db,
            collection_name=mongo_collection,
        )

        if replace_execution_id:
            deleted = collection.delete_many({"execution_id": execution_id})
            print(
                f"[Mongo] Documentos previos eliminados para execution_id={execution_id}: "
                f"{deleted.deleted_count}"
            )

        result = collection.insert_many(docs)
        inserted_count = len(result.inserted_ids)

        consumer.commit(asynchronous=False)
        print(
            f"[Mongo] Insertados {inserted_count} documentos en "
            f"{collection.database.name}.{collection.name} y offsets confirmados."
        )
        return inserted_count

    finally:
        consumer.close()
        if mongo_client is not None:
            mongo_client.close()


def read_mongo_to_raw(
    execution_id: str,
    *,
    bucket: Optional[str] = None,
    mongo_host: Optional[str] = None,
    mongo_port: Optional[int] = None,
    mongo_user: Optional[str] = None,
    mongo_password: Optional[str] = None,
    mongo_db: Optional[str] = None,
    mongo_collection: Optional[str] = None,
) -> str:
    """
    Lee desde MongoDB los documentos correspondientes a `execution_id`
    y los persiste como JSON en RustFS (capa Raw), devolviendo `raw_key`.
    """
    target_bucket = bucket or os.getenv("RUSTFS_BUCKET", "datalake")
    mongo_client = None

    try:
        mongo_client, collection = get_mongo_collection(
            host=mongo_host,
            port=mongo_port,
            user=mongo_user,
            password=mongo_password,
            db_name=mongo_db,
            collection_name=mongo_collection,
        )

        cursor = collection.find({"execution_id": execution_id})
        records: List[Dict[str, Any]] = []

        for doc in cursor:
            cleaned = {
                k: v
                for k, v in doc.items()
                if k
                not in {
                    "_id",
                    "execution_id",
                    "source_system",
                    "ingestion_timestamp",
                    "ingestion_date",
                }
            }
            records.append(cleaned)

        if not records:
            raise RuntimeError(
                f"[Mongo -> Raw] No se encontraron documentos en MongoDB para "
                f"execution_id={execution_id}"
            )

        s3 = _get_s3_client()
        _ensure_bucket(s3, target_bucket)

        raw_folder = f"raw/raw_random_users_{execution_id}"
        raw_key = f"{raw_folder}/random_users.json"

        body = json.dumps(
            records,
            ensure_ascii=False,
            indent=2,
            default=str,
        )

        s3.put_object(
            Bucket=target_bucket,
            Key=raw_key,
            Body=body.encode("utf-8"),
            ContentType="application/json",
        )

        print(
            f"[Mongo -> Raw] Guardados {len(records)} registros en "
            f"s3://{target_bucket}/{raw_key}"
        )
        return raw_key

    finally:
        if mongo_client is not None:
            mongo_client.close()