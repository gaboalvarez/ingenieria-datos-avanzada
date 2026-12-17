
import os
import json
import logging
import requests

from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

# --------------------------------
# CONFIGURACION
# --------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

KAFKA_TOPIC = "randomusers"

API_URL = "https://randomuser.me/api/"


# --------------------------------
# 1. CREAR TOPIC SI NO EXISTE
# --------------------------------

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

    for topic_name, future in futures.items():
        try:
            future.result()
            logging.info(f"Topic creado: {topic_name}")

        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                logging.info(f"El topic {topic_name} ya existe")
            else:
                raise


# --------------------------------
# 2. EXTRACT - CONSUMIR API
# --------------------------------

def extract_users(quantity=10):

    response = requests.get(
        API_URL,
        params={"results": quantity},
        timeout=30
    )

    response.raise_for_status()

    data = response.json()

    return data["results"]


# --------------------------------
# 3. TRANSFORM - PROCESAR JSON
# --------------------------------

def transform_user(user):

    return {
        "id": user["login"]["uuid"],
        "gender": user["gender"],
        "first_name": user["name"]["first"],
        "last_name": user["name"]["last"],
        "email": user["email"],
        "country": user["location"]["country"],
        "city": user["location"]["city"],
        "postcode": user["location"]["postcode"],
        "date_of_birth": user["dob"]["date"],
        "age": user["dob"]["age"],
        "phone": user["phone"],
        "nationality": user["nat"],
        "picture": user["picture"]["large"]
    }


# --------------------------------
# 4. LOAD - PUBLICAR EN KAFKA
# --------------------------------

def delivery_report(err, msg):

    if err is not None:
        logging.error(f"Error publicando mensaje: {err}")
    else:
        logging.info(
            f"Mensaje enviado | Topic: {msg.topic()} "
            f"| Partition: {msg.partition()} "
            f"| Offset: {msg.offset()}"
        )


def publish_users(users):

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "randomuser-producer",
        "acks": "all",
        "enable.idempotence": True
    })

    for user in users:

        transformed_user = transform_user(user)

        message = json.dumps(
            transformed_user,
            ensure_ascii=False
        )

        producer.produce(
            topic=KAFKA_TOPIC,
            key=transformed_user["id"],
            value=message.encode("utf-8"),
            callback=delivery_report
        )

        producer.poll(0)

    # Esperar confirmacion de entrega de todos los mensajes
    remaining = producer.flush(30)

    if remaining > 0:
        raise RuntimeError(
            f"Quedaron {remaining} mensajes sin entregar"
        )


# --------------------------------
# 5. EJECUCION PRINCIPAL
# --------------------------------

def run_producer(quantity=10):

    logging.info("Iniciando proceso ETL RandomUser")

    create_topic()

    users = extract_users(quantity)

    logging.info(f"Usuarios obtenidos: {len(users)}")

    publish_users(users)

    logging.info("Proceso ETL finalizado correctamente")


if __name__ == "__main__":

    logging.basicConfig(level=logging.INFO)

    run_producer(quantity=10)
