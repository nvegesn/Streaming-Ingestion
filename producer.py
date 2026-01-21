import time
import json
import random
import uuid
import argparse
from concurrent.futures import ThreadPoolExecutor
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

import os
# Configuration
TOPIC_NAME = "user_activity_stream"
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094")

# Load Avro Schema
def load_schema(schema_path="user_record.avsc"):
    with open(schema_path, "r") as f:
        return f.read()

# Mock Data Generator
class DataGenerator:
    def __init__(self):
        self.activities = ["view", "click", "purchase", "dropout", "login"]
        self.devices = ["mobile", "desktop", "tablet"]
        self.pages = [f"page_{i}" for i in range(100)]

    def get_record(self):
        return {
            "user_id": str(uuid.uuid4()),
            "activity_type": random.choice(self.activities),
            "timestamp": int(time.time() * 1000),
            "page_id": random.choice(self.pages),
            "device_type": random.choice(self.devices)
        }

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for record {msg.key()}: {err}")
    # avoid printing success to save I/O overhead in high perf test

def produce_thread(thread_id, num_records, schema_str):
    # Serializer Config
    # Switched to JSON for broader compatibility with Logstash
    # Use StringSerializer for JSON
    string_serializer = StringSerializer('utf_8')

    producer_conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'client.id': 'python-producer',
        'acks': '1',                     # Speed over durability for this demo
        'retries': 3,
        'linger.ms': 10,                 # Batching
        'batch.num.messages': 1000
    }

    producer = SerializingProducer(producer_conf)
    generator = DataGenerator()
    
    print(f"Thread {thread_id} starting... targeting {num_records} records.")
    print(f"Producing to topic '{TOPIC_NAME}'...")
    
    start_time = time.time()
    for i in range(num_records):
        record = generator.get_record()
        try:
            # Serialize to JSON string
            json_record = json.dumps(record)
            
            producer.produce(
                topic=TOPIC_NAME, 
                key=record['user_id'], 
                value=string_serializer(json_record),  # Send as JSON string
                on_delivery=delivery_report
            )
            
            # Poll regularly to handle delivery reports and local queue
            if i % 1000 == 0:
                producer.poll(0)
                
        except ValueError:
            print("Invalid input, discarding record...")
            continue
    
    producer.flush()
    end_time = time.time()
    duration = end_time - start_time
    rate = num_records / duration
    print(f"Thread {thread_id} finished. {num_records} records in {duration:.2f}s ({rate:.0f} rec/s)")

def main():
    parser = argparse.ArgumentParser(description="High Perf Kafka Producer")
    parser.add_argument("--records", type=int, default=100000, help="Total records to produce")
    parser.add_argument("--processes", type=int, default=4, help="Number of processes")
    args = parser.parse_args()

    schema_str = load_schema()
    records_per_process = args.records // args.processes
    
    # Use ProcessPoolExecutor to bypass GIL and utilize multiple cores
    from concurrent.futures import ProcessPoolExecutor
    with ProcessPoolExecutor(max_workers=args.processes) as executor:
        futures = [executor.submit(produce_thread, i, records_per_process, schema_str) for i in range(args.processes)]
        
        for future in futures:
            try:
                future.result()
            except Exception as e:
                print(f"Process failed: {e}")
            
    print("All processes completed.")

if __name__ == "__main__":
    main()
