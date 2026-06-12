# Smart Factory IoT Telemetry Stream Processing Pipeline

A robust, fault-tolerant, and real-time stream processing pipeline designed to ingest, validate, and monitor telemetry data from 50 IoT sensors across a smart factory. This project leverages **Apache Kafka** as a central event bus, **Kafka Connect** for no-code MQTT ingestion, **Confluent Schema Registry** to manage schema evolution, and a **Dead Letter Queue (DLQ) Recovery service** to process and restore malformed metrics.

---

## 🏗️ System Architecture

The pipeline consists of the following components orchestrated via Docker Compose:

```
                  +-----------------------+
                  |  50 Simulated Sensors |
                  +-----------+-----------+
                              | (MQTT Protocols)
                              v
                      +-------+------+
                      |  MQTT Broker |
                      +-------+------+
                              |
                              v
                     +--------+--------+
                     |  Kafka Connect  | <---> [ Schema Registry ]
                     +--------+--------+
                              |
              +---------------+---------------+
              | (Valid Avro)                  | (Malformed JSON/Text)
              v                               v
       +------+------+                 +------+------+
       | raw-sensors |                 |  sensor-dlq | (DLQ)
       +------+------+                 +------+------+
              |                               |
              +--------------+                v
              |              |         +------+------+
              v              |         |    DLQ      |
     +--------+--------+     |         |  Processor  |
     |   Dashboard     |     |         +------+------+
     |  State Router   |     |                |
     +--------+--------+     |                | (Recovered v1 Avro)
              |              |                v
              v              +----------------+
  +-----------+------------+
  |  sensor-current-state  | (Log-Compacted)
  +-----------+------------+
              |
              v
     +--------+--------+
     |   Monitoring    |
     |   Dashboard     | (Port 5000)
     +-----------------+
```

### Data Flow Execution:
1. **Sensor Simulator**: Generates real-time sensor metrics using randomized Avro schemas (v1, v2, and v3) and publishes them to structured MQTT topics (`factory/line/{line_id}/sensor/{sensor_id}`). The simulator intentionally introduces a **10% probability of malformed JSON/text data** to test the system's resilience.
2. **Ingestion & Validation**: **Kafka Connect** uses the `MqttSourceConnector` and `AvroConverter` to subscribe to the MQTT broker and validate incoming payloads against the Schema Registry.
   * **Valid payloads** are serialized and written directly to the `raw-sensors` topic.
   * **Malformed payloads** are redirected to the `sensor-dlq` Dead Letter Queue topic.
3. **DLQ Recovery Processor**: A custom microservice listens to `sensor-dlq`, reads serialization headers to log the error cause, parses raw JSON payloads, reconstructs them into valid `v1` Avro records, and republishes them to `raw-sensors`.
4. **Log-Compacted State Router**: Consumes from `raw-sensors` and republishes values to `sensor-current-state` using the `sensor_id` as the message key. The topic has a `compact` policy configuration to guarantee only the latest reading for each sensor is kept.
5. **Dashboard Backend & Frontend**: A Flask backend consumes from the Kafka topics to serve live endpoints, and a CSS/JS frontend visualizes the system state in real time.

---

## 🛠️ Tech Stack
* **Central Backbone**: Apache Kafka, Apache Zookeeper
* **Ingestion Worker**: Kafka Connect (`confluentinc/cp-kafka-connect`)
* **Contract/Schema Management**: Confluent Schema Registry, Apache Avro
* **MQTT Broker**: Eclipse Mosquitto
* **Languages**: Python (Flask, Confluent-Kafka, Fastavro)
* **Frontend**: HTML5, Vanilla CSS (harmonious dark/glassmorphic theme), Vanilla JavaScript

---

## 🚀 Getting Started

### Prerequisites
* Docker
* Docker Compose

### Running the Stack
1. Clone the repository and navigate to the directory:
   ```bash
   git clone https://github.com/NandiniJerripothula-14/smartfactory-stream.git
   cd smartfactory-stream
   ```
2. Initialize environment configurations:
   ```bash
   cp .env.example .env
   ```
3. Build and launch all services:
   ```bash
   docker compose up -d --build
   ```
4. Verify all containers are healthy:
   ```bash
   docker compose ps
   ```
5. Open your web browser and navigate to the monitoring dashboard:
   ```
   http://localhost:5000
   ```

---

## 🔄 Schema Evolution

We simulate the following schema lifecycle under the `raw-sensors-value` subject:
* **v1 (`sensor_v1.avsc`)**: Contains `sensor_id` (long), `temperature` (double), and `timestamp` (long).
* **v2 (`sensor_v2.avsc`)**: Adds a `humidity` (double) field with a default value of `0.0` (Backward compatible change).
* **v3 (`sensor_v3.avsc`)**: Renames `temperature` to `temp_celsius` (Breaking schema change, requiring a subject compatibility level of `NONE`).

---

## 📊 Monitoring Dashboard Features
* **Sensor Grid**: A 5x10 visual grid indicating sensor temperature ranges (Green: `< 30°C`, Yellow: `30-40°C`, Red: `> 40°C`) using state from the compacted topic.
* **Sensor History**: Interactive popups showing the last 20 readings for any selected sensor.
* **DLQ Monitor**: Displays the live total DLQ counts and logs incoming malformed records.
* **Schema Version Distribution Chart**: A dynamic chart illustrating the distribution of v1, v2, and v3 schema versions active across the pipeline.
* **Auto-Refresh**: Polls the telemetry API every `1.5s` to provide real-time updates.

---

## 🧪 Verification
You can execute the automated test suite locally to verify pipeline integrity:
```bash
python test_suite.py
```
