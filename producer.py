import time
import json
from kafka import KafkaProducer
from simulation import create_driver_ping, create_rider_demand, TOTAL_DRIVERS, random

# Initialize Kafka Producer
# Double check this block inside producer.py
producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],  # Ensure this is 127.0.0.1, matching docker
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8') if k else None
)

DRIVER_TOPIC = 'driver-telemetry'
RIDER_TOPIC = 'rider-demand'

def stream_to_kafka():
    print(f"📡 Ingesting live streams into Kafka topics: '{DRIVER_TOPIC}' & '{RIDER_TOPIC}'...")
    
    while True:
        # 1. Driver stream
        for _ in range(random.randint(10, 20)):
            random_driver_id = random.randint(1, TOTAL_DRIVERS)
            data = create_driver_ping(random_driver_id)
            
            # Key partitioning by h3_index ensures spatial locality
            producer.send(DRIVER_TOPIC, key=data['h3_index'], value=data)
            
        # 2. Rider stream
        for _ in range(random.randint(3, 8)):
            data = create_rider_demand()
            producer.send(RIDER_TOPIC, key=data['h3_index'], value=data)
            
        # Flush to send batch messages immediately
        producer.flush()
        time.sleep(1)

if __name__ == "__main__":
    stream_to_kafka()