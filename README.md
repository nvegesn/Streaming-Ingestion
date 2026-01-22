# Kafka to Iceberg Streaming Pipeline

This project implements a High-Performance Streaming Pipeline that ingests user activity data from **Kafka**, processes it using **Spark Structured Streaming**, and stores it in an **Apache Iceberg** table (`local.db.user_activity`) on the local filesystem.

## Architecture

1.  **Producer**: A Python script (`producer.py`) generates synthetic user activity data (JSON) and pushes it to a Kafka topic (`user_activity_stream`).
2.  **Message Broker**: A 3-node **Kafka** cluster manages the data stream.
3.  **Stream Processing**: **Spark Structured Streaming** (running on a Master + 3 Workers) reads from Kafka, parses JSON, and commits data to the Iceberg table.
4.  **Storage**: **Apache Iceberg** (using Hadoop Catalog) manages table metadata and data files on the local disk (`warehouse/`).
5.  **Interactive Querying**: **JupyterLab** (PySpark) is provided to interactively query and analyze the Iceberg table.

## Prerequisites

-   **Docker Desktop** (Running and configured)
-   **Python 3.9+**
-   **PowerShell** (for Windows commands)

## Setup

1.  **Install Python Dependencies:**
    (Optional: Create a virtual environment first)
    ```powershell
    pip install confluent_kafka faker
    ```

2.  **Start the Stack:**
    Spin up Kafka, Spark, and Jupyter services.
    ```powershell
    docker-compose up -d
    ```
    *Note: This mounts the local `./warehouse` directory to `/app/warehouse` in all Spark/Jupyter containers.*

## Usage

### 1. Generate Data
Start the producer to send data to Kafka. It sends 100k records by default.
```powershell
python producer.py
```

### 2. Run the Streaming Job
Submit the Spark job to the cluster. This job will run indefinitely, processing new data from Kafka.
```powershell
docker exec -u 0 spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-avro_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3 \
    /app/streaming_job.py
```

### 3. Verify Data (JupyterLab)
Access the JupyterLab interface to query the Iceberg table.

-   **URL**: `http://localhost:8888`
-   **Token**: Check logs via `docker logs jupyter` (or look for the token printed in console).

**Example Query Notebook:**
Create a Python notebook and run:
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("IcebergViewer") \
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "/app/warehouse") \
    .getOrCreate()

spark.sql("SELECT * FROM local.db.user_activity LIMIT 20").show()
```

## Warehouse Structure
The data is stored in the `warehouse/` directory:
-   `db/user_activity/metadata/`: Iceberg metadata files (v1.metadata.json, snapshots, manifests).
-   `db/user_activity/data/`: Parquet data files containing the actual records.

## Troubleshooting
-   **Permission Denied**: If you see permission errors, ensure containers (Spark Workers) are running as `root` (configured in `docker-compose.yml`) or that the host `warehouse` directory has open permissions (`god mode`).
-   **No Data**: Check `startOffsets` in `streaming_job.py`. It is set to `earliest` to catch up on old data. Ensure the Producer actually ran.
# Streaming-Ingestion
