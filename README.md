# Real-Time Data Engineering Pipeline

A real-time data engineering project that captures customer purchase events, processes streaming data, and stores the results in a PostgreSQL database.

The pipeline uses Python to generate customer events, Apache Kafka to handle data streaming, and PySpark to process incoming records. PostgreSQL is used to store the processed data for further analysis.

## Project Overview

In this project, I built a data pipeline to understand how real-time data moves between different systems.

Instead of working with static datasets, the pipeline continuously generates customer transaction events and streams them through Kafka. PySpark reads and processes these events before storing them in PostgreSQL.

The complete environment runs using Docker, making it easier to manage the different services.

## Architecture

```text
Customer Data Generator
          |
          v
     Python Producer
          |
          v
      Apache Kafka
          |
          v
    PySpark Streaming
          |
          v
      PostgreSQL
          |
          v
   Stored Customer Data
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Event generation and data production |
| Apache Kafka | Real-time event streaming |
| PySpark | Stream processing |
| PostgreSQL | Structured data storage |
| Docker | Container management |
| SQL | Database queries and validation |
| Git & GitHub | Version control |

## Project Structure

```text
Real-Time-Data-Engineering/
│
├── config/
│   └── config.py
│
├── src/
│   ├── consumer.py
│   ├── data_generator.py
│   ├── producer.py
│   └── spark_streaming.py
│
├── tests/
│   └── test_producer.py
│
├── docker-compose.yml
├── requirements.txt
├── .gitignore
└── README.md
```

## Pipeline Workflow

**1. Data Generation**

Python generates sample customer purchase events containing information such as customer ID, product details, purchase amount, payment method, and city.

**2. Data Streaming**

The Python producer sends generated events to an Apache Kafka topic named `customer-events`.

**3. Stream Processing**

PySpark reads the incoming Kafka messages and processes the streaming data.

**4. Data Storage**

Processed customer records are inserted into a PostgreSQL database for structured storage and querying.

**5. Containerization**

Docker is used to run and manage Kafka, Spark, and PostgreSQL services.

## Sample Data Fields

The pipeline works with customer transaction information such as:

- Event ID
- Customer ID
- Customer Name
- Product Category
- Product Name
- Purchase Amount
- Payment Method
- City
- Event Type
- Event Timestamp

## Getting Started

### Prerequisites

Make sure the following tools are installed:

- Python
- Docker Desktop
- Git
- Apache Kafka and Spark containers through Docker

### 1. Clone the repository

```bash
git clone https://github.com/nikithachimala-ops/Real-Time-Data-engineering-Pipeline.git
```

```bash
cd Real-Time-Data-engineering-Pipeline
```

### 2. Create a virtual environment

```bash
python -m venv venv
```

Activate it on Windows:

```powershell
venv\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Docker services

```bash
docker compose up -d
```

### 5. Start the Python producer

In a separate terminal:

```bash
python src/producer.py
```

### 6. Run the Spark streaming application

Run the Spark application inside the Spark container using the required Kafka and PostgreSQL connectors:

```bash
docker exec -it data-engineering-spark /opt/spark/bin/spark-submit --master "local[*]" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3,org.postgresql:postgresql:42.7.7 src/spark_streaming.py
```

## Database Validation

Connect to PostgreSQL and check the records stored in the database.

```sql
SELECT * FROM customer_events;
```

To check the total number of processed records:

```sql
SELECT COUNT(*) FROM customer_events;
```

## Key Learning Outcomes

- Understanding real-time data ingestion using Apache Kafka.
- Working with producers, consumers, and Kafka topics.
- Processing streaming data using PySpark.
- Connecting a streaming application to PostgreSQL.
- Managing multiple services using Docker.
- Building an end-to-end data engineering workflow.

## Future Improvements

- Integrate AWS S3 for data storage.
- Add data quality checks and validation.
- Build a monitoring dashboard.
- Implement automated deployment using CI/CD.

---

## Project: Real-Time Data Engineering Pipeline  
## Focus: Data Engineering, Streaming Data, Distributed Processing
