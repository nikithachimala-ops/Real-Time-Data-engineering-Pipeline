import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)


KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "customer-events"

POSTGRES_URL = "jdbc:postgresql://postgres:5432/customer_db"
POSTGRES_TABLE = "customer_events"
POSTGRES_USER = "datauser"
POSTGRES_PASSWORD = "data_pass_123"

SPARK_APP_NAME = "RealTimeCustomerDataPipeline"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CHECKPOINT_DIR = PROJECT_ROOT / "data" / "spark_checkpoint"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


customer_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("purchase_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("city", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", TimestampType(), True)
])


def create_spark_session():

    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark Session created successfully!")

    return spark


def read_from_kafka(spark):

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    logger.info("Connected to Kafka topic: %s", KAFKA_TOPIC)

    return kafka_stream


def process_customer_events(kafka_stream):

    parsed_stream = (
        kafka_stream
        .select(
            from_json(
                col("value").cast("string"),
                customer_schema
            ).alias("event")
        )
        .select("event.*")
        .filter(col("event_id").isNotNull())
    )

    return parsed_stream


def write_to_postgres(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    (
        batch_df.write
        .format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", POSTGRES_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )

    logger.info(
        "Batch %s successfully saved to PostgreSQL",
        batch_id
    )


def start_streaming(spark):

    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    kafka_stream = read_from_kafka(spark)

    customer_stream = process_customer_events(kafka_stream)

    query = (
        customer_stream.writeStream
        .outputMode("append")
        .foreachBatch(write_to_postgres)
        .option(
            "checkpointLocation",
            CHECKPOINT_DIR.as_uri()
        )
        .start()
    )

    logger.info("PySpark streaming started!")
    logger.info("Saving customer events to PostgreSQL...")

    query.awaitTermination()


def main():

    spark = None

    try:
        spark = create_spark_session()
        start_streaming(spark)

    except KeyboardInterrupt:
        logger.info("Streaming stopped by user.")

    except Exception:
        logger.exception("PySpark streaming failed.")
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark Session stopped.")


if __name__ == "__main__":
    main()