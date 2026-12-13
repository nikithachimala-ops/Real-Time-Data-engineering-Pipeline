import json
import logging
import time

from kafka import KafkaProducer
from data_generator import generate_customer_event


# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

KAFKA_TOPIC = "customer-events"
KAFKA_SERVER = "localhost:9092"
EVENT_INTERVAL = 2


def create_kafka_producer():

    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda event: json.dumps(event).encode("utf-8"),
        acks="all",
        retries=5
    )


def start_producer():

    producer = None

    try:
        producer = create_kafka_producer()

        logging.info("Connected to Kafka successfully!")
        logging.info("Starting customer event generation...")

        while True:

            event = generate_customer_event()

            producer.send(KAFKA_TOPIC, value=event)

            producer.flush()

            logging.info(
                "Event sent successfully | Customer ID: %s | Amount: %.2f",
                event["customer_id"],
                event["purchase_amount"]
            )

            time.sleep(EVENT_INTERVAL)

    except KeyboardInterrupt:
        logging.info("Producer stopped by user.")

    except Exception:
        logging.exception("Producer encountered an error.")

    finally:
        if producer is not None:
            producer.close()
            logging.info("Kafka producer connection closed.")


if __name__ == "__main__":
    start_producer()