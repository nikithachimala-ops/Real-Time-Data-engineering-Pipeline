
import os

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "customer-events")

# PostgreSQL Configuration
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "customer_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "datauser")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

# Spark Configuration
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_APP_NAME = "RealTimeDataEngineeringPipeline"

# Database Configuration
POSTGRES_TABLE = "customer_events"

JDBC_URL = (
    f"jdbc:postgresql://{POSTGRES_HOST}:"
    f"{POSTGRES_PORT}/{POSTGRES_DB}"
)

# Streaming Configuration
CHECKPOINT_LOCATION = "data/spark_checkpoint"
