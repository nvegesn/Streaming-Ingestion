from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, sum as _sum, window
from pyspark.sql.avro.functions import from_avro
import time

import os

# Configuration
# Default to Docker network names (kafka1, elasticsearch)
# Can be overridden by env vars if running locally on host
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:29092,kafka2:29092,kafka3:29092")
TOPIC_NAME = "user_activity_stream"
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")


# Minimal Avro Schema in JSON format (Needs to match registry/producer)
# In production, fetch this from Schema Registry using an API call
# Spark DDL Schema for JSON parsing
USER_ACTIVITY_SCHEMA_DDL = "user_id STRING, activity_type STRING, timestamp LONG, page_id STRING, device_type STRING"

def main():
    spark = SparkSession.builder \
        .appName("KafkaSparkHighPerfPipeline") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-avro_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.local.type", "hadoop") \
        .config("spark.sql.catalog.local.warehouse", "/app/warehouse") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Ensure Iceberg namespace exists
    spark.sql("CREATE DATABASE IF NOT EXISTS local.db")

    # 1. Read from Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", TOPIC_NAME) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    # 2. Parse JSON
    # Schema for parsing
    schema = from_json(col("value").cast("string"), USER_ACTIVITY_SCHEMA_DDL).alias("data")

    parsed_df = df.select(schema, col("timestamp").alias("kafka_ts")) \
        .select("data.*", "kafka_ts")

    # 3. Processing / Aggregation
    # Example: Count activities by type per 10 second window
    # Convert long timestamp to timestamp type if needed
    processed_df = parsed_df \
        .withColumn("event_time", (col("timestamp") / 1000).cast("timestamp")) \
        .withWatermark("event_time", "1 minute") \
        .groupBy(
            window(col("event_time"), "10 seconds"),
            col("activity_type")
        ) \
        .count()

    # 4. Write to Console (Debugging)
    # query_console = processed_df.writeStream \
    #     .outputMode("update") \
    #     .format("console") \
    #     .option("truncate", "false") \
    #     .trigger(processingTime="5 seconds") \
    #     .start()

    # 5. Write to Iceberg (Data Lake Sink)
    query_iceberg = parsed_df.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .trigger(processingTime="10 seconds") \
        .option("checkpointLocation", "/tmp/spark-checkpoints/iceberg-sink") \
        .toTable("local.db.user_activity")

    # query_console.awaitTermination()
    query_iceberg.awaitTermination()

if __name__ == "__main__":
    main()
