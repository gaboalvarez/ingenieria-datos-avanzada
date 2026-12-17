
import os
import json
import logging
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer, KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

KAFKA_TOPIC = "randomusers"
API_URL = "https://randomuser.me/api/"


def create_topic():
    admin = AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS
    })

    topic = NewTopic(
        KAFKA_TOPIC,
        num_partitions=3,
        replication_factor=1
    )

    futures = admin.create_topics([topic])

    for _, future in futures.items():
        try:
            future.result()
            logging.info("Topic creado: %s", KAFKA_TOPIC)
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                logging.info("El topic ya existe.")
            else:
                raise


def extract_users(quantity=10):
    response = requests.get(
        API_URL,
        params={"results": quantity},
        timeout=30
    )

    response.raise_for_status()

    return response.json()["results"]


def transform_user(user):
    return {
        "id": user["login"]["uuid"],
        "gender": user["gender"],
        "first_name": user["name"]["first"],
        "last_name": user["name"]["last"],
        "email": user["email"],
        "country": user["location"]["country"],
        "city": user["location"]["city"],
        "state": user["location"]["state"],
        "postcode": str(user["location"]["postcode"]),
        "dob_date": user["dob"]["date"],
        "dob_age": user["dob"]["age"],
        "phone": user["phone"],
        "nationality": user["nat"],
        "picture": user["picture"]["large"]
    }


def delivery_report(err, msg):
    if err is not None:
        logging.error("Error entregando mensaje: %s", err)
    else:
        logging.info(
            "Mensaje enviado | topic=%s | partition=%s",
            msg.topic(),
            msg.partition()
        )


def publish_users(users, batch_id):
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True
    })

    for user in users:
        transformed = transform_user(user)

        producer.produce(
            topic=KAFKA_TOPIC,
            key=transformed["id"],
            value=json.dumps(transformed, ensure_ascii=False),
            headers=[
                ("batch_id", batch_id.encode("utf-8"))
            ],
            callback=delivery_report
        )

        producer.poll(0)

    remaining = producer.flush(30)

    if remaining > 0:
        raise RuntimeError(
            f"Quedaron {remaining} mensajes sin entregar."
        )

    logging.info(
        "%s usuarios publicados. Batch ID: %s",
        len(users),
        batch_id
    )


def run_producer(quantity=10, batch_id=None):
    if batch_id is None:
        batch_id = datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%S"
        )

    logging.info("Iniciando productor. Batch ID: %s", batch_id)

    create_topic()

    users = extract_users(quantity)

    publish_users(users, batch_id)

    return batch_id
