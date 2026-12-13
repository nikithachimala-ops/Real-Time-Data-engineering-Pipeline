
import json
import logging
from kafka import KafkaConsumer

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "customer-events"
KAFKA_GROUP_ID = "customer-data-consumer"

# Logging Configuration
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def create_consumer():
    """Create and configure a Kafka consumer."""
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda message: json.loads(
            message.decode("utf-8")
        )
    )

def consume_events():
    """Read customer events from Kafka."""
    consumer = create_consumer()

    logging.info("Listening for customer events...")

    try:
        for message in consumer:
            event = message.value

            print("\nCustomer Event Received")
            print("-" * 40)

            for key, value in event.items():
                print(f"{key}: {value}")

    except KeyboardInterrupt:
        logging.info("Consumer stopped by user.")

    except Exception as error:
        logging.error("Consumer error: %s", error)

    finally:
        consumer.close()
        logging.info("Kafka consumer closed.")

if __name__ == "__main__":
    consume_events()
