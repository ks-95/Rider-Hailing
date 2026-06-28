# GoDrive Real-Time Infrastructure Pipeline

An end-to-end event-driven streaming pipeline simulating live driver vehicle telemetry utilizing an automated sub-second messaging queue architecture.

## 🛠️ Tech Stack
* **Language:** Python 3
* **Streaming Architecture:** Apache Kafka (KRaft mode via Docker Engine)
* **Ingestion Loop:** `producer.py` (automated event emulator) & `consumer.py`

## 🏃 How to Run Locally
1. Start the Kafka broker container:
   `docker start rider-hailing-kafka-1`
2. Start the consumer thread:
   `python consumer.py`
3. Run the live telematics simulation:
   `python producer.py`
