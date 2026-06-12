import socket
import time
import json
import random
import struct
import io
import requests
from fastavro import parse_schema, schemaless_writer
from confluent_kafka.admin import AdminClient, NewTopic
import paho.mqtt.client as mqtt

def wait_for_port(host, port, timeout=60):
    start_time = time.time()
    while True:
        try:
            with socket.create_connection((host, port), timeout=2):
                print(f"Service {host}:{port} is available.")
                return True
        except (socket.timeout, ConnectionRefusedError):
            pass
        if time.time() - start_time > timeout:
            raise TimeoutError(f"Timeout waiting for service {host}:{port}")
        print(f"Waiting for {host}:{port}...")
        time.sleep(2)

def wait_for_schema_registry(url, timeout=60):
    start_time = time.time()
    while True:
        try:
            r = requests.get(f"{url}/subjects")
            if r.status_code == 200:
                print("Schema Registry is available.")
                return True
        except requests.exceptions.RequestException:
            pass
        if time.time() - start_time > timeout:
            raise TimeoutError("Timeout waiting for Schema Registry")
        print("Waiting for Schema Registry...")
        time.sleep(2)

def wait_for_connect(url, timeout=120):
    start_time = time.time()
    while True:
        try:
            r = requests.get(url)
            if r.status_code == 200:
                print("Kafka Connect is available.")
                return True
        except requests.exceptions.RequestException:
            pass
        if time.time() - start_time > timeout:
            raise TimeoutError("Timeout waiting for Kafka Connect")
        print("Waiting for Kafka Connect...")
        time.sleep(2)

def create_kafka_topics(bootstrap_servers):
    print("Connecting to Kafka to verify/create topics...")
    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})
    topics = [
        NewTopic("raw-sensors", num_partitions=1, replication_factor=1),
        NewTopic("sensor-dlq", num_partitions=1, replication_factor=1),
        NewTopic("sensor-current-state", num_partitions=1, replication_factor=1,
                 config={"cleanup.policy": "compact"})
    ]
    fs = admin_client.create_topics(topics)
    for topic, f in fs.items():
        try:
            f.result()
            print(f"Topic '{topic}' created successfully.")
        except Exception as e:
            print(f"Topic '{topic}' creation check: {e}")

def register_schemas(registry_url):
    subject = "raw-sensors-value"
    with open("schemas/sensor_v1.avsc", "r") as f:
        v1_schema_str = f.read()
    with open("schemas/sensor_v2.avsc", "r") as f:
        v2_schema_str = f.read()
    with open("schemas/sensor_v3.avsc", "r") as f:
        v3_schema_str = f.read()
        
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    
    # 1. Register v1
    r = requests.post(f"{registry_url}/subjects/{subject}/versions",
                      headers=headers,
                      json={"schema": v1_schema_str})
    r.raise_for_status()
    v1_id = r.json()["id"]
    print(f"Registered Schema v1 with ID: {v1_id}")
    
    # 2. Set compatibility to NONE so that v3 can be registered
    r = requests.put(f"{registry_url}/config/{subject}",
                     headers=headers,
                     json={"compatibility": "NONE"})
    r.raise_for_status()
    print("Set compatibility level of 'raw-sensors-value' to NONE")
    
    # 3. Register v2
    r = requests.post(f"{registry_url}/subjects/{subject}/versions",
                      headers=headers,
                      json={"schema": v2_schema_str})
    r.raise_for_status()
    v2_id = r.json()["id"]
    print(f"Registered Schema v2 with ID: {v2_id}")
    
    # 4. Register v3
    r = requests.post(f"{registry_url}/subjects/{subject}/versions",
                      headers=headers,
                      json={"schema": v3_schema_str})
    r.raise_for_status()
    v3_id = r.json()["id"]
    print(f"Registered Schema v3 with ID: {v3_id}")
    
    # Verify versions
    r = requests.get(f"{registry_url}/subjects/{subject}/versions")
    print("Current versions in registry:", r.json())
    
    return {
        1: v1_id, 
        2: v2_id, 
        3: v3_id
    }, {
        1: parse_schema(json.loads(v1_schema_str)),
        2: parse_schema(json.loads(v2_schema_str)),
        3: parse_schema(json.loads(v3_schema_str))
    }

def setup_connector(connect_url, registry_url):
    connector_name = "mqtt-source-factory-1"
    headers = {"Content-Type": "application/json"}
    
    r = requests.get(f"{connect_url}/{connector_name}", headers=headers)
    if r.status_code == 200:
        print(f"Connector '{connector_name}' already exists. Deleting first...")
        requests.delete(f"{connect_url}/{connector_name}", headers=headers)
        time.sleep(2)
        
    config = {
        "name": connector_name,
        "config": {
            "connector.class": "io.confluent.connect.mqtt.MqttSourceConnector",
            "tasks.max": "1",
            "mqtt.server.uri": "tcp://mqtt-broker:1883",
            "mqtt.topics": "factory/line/#",
            "kafka.topic": "raw-sensors",
            "key.converter": "org.apache.kafka.connect.storage.StringConverter",
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": registry_url,
            "errors.tolerance": "all",
            "errors.log.enable": "true",
            "errors.deadletterqueue.topic.name": "sensor-dlq",
            "errors.deadletterqueue.context.headers.enable": "true",
            "confluent.topic.bootstrap.servers": "kafka:29092",
            "confluent.topic.replication.factor": "1",
            "confluent.license.topic.replication.factor": "1"
        }
    }
    
    r = requests.post(connect_url, headers=headers, json=config)
    if r.status_code not in [200, 201]:
        print("ERROR response from Kafka Connect:", r.text)
    r.raise_for_status()
    print(f"Connector '{connector_name}' deployed successfully.")

def serialize_avro(record, schema, schema_id):
    buf = io.BytesIO()
    buf.write(b'\x00')
    buf.write(struct.pack('>I', schema_id))
    schemaless_writer(buf, schema, record)
    return buf.getvalue()

def start_simulation(mqtt_host, mqtt_port, schema_ids, schemas):
    client = mqtt.Client(client_id="sensor_simulator_paho")
    client.connect(mqtt_host, mqtt_port, 60)
    client.loop_start()
    
    try:
        with open("/tmp/healthy", "w") as f:
            f.write("healthy")
        print("Simulator healthcheck file created at /tmp/healthy")
    except Exception as e:
        print(f"Failed to create healthcheck file: {e}")
    
    print("Starting sensor data simulation loop...")
    try:
        while True:
            sensor_id = random.randint(1, 50)
            line_id = (sensor_id - 1) // 10 + 1
            topic = f"factory/line/{line_id}/sensor/{sensor_id}"
            
            # 10% probability of malformed data
            if random.random() < 0.10:
                is_json = random.random() < 0.5
                if is_json:
                    payload = json.dumps({
                        "sensor_id": sensor_id,
                        "temperature": round(random.uniform(20.0, 45.0), 2),
                        "timestamp": int(time.time() * 1000)
                    }).encode('utf-8')
                    print(f"[MALFORMED JSON] Publishing to MQTT topic '{topic}'")
                else:
                    payload = f"sensor_id:{sensor_id};temp:err;ts:{int(time.time()*1000)}".encode('utf-8')
                    print(f"[MALFORMED TEXT] Publishing to MQTT topic '{topic}'")
            else:
                version = random.choice([1, 2, 3])
                temp = round(random.uniform(20.0, 45.0), 2)
                hum = round(random.uniform(30.0, 80.0), 2)
                timestamp_ms = int(time.time() * 1000)
                
                if version == 1:
                    record = {
                        "sensor_id": sensor_id,
                        "temperature": temp,
                        "timestamp": timestamp_ms
                    }
                elif version == 2:
                    record = {
                        "sensor_id": sensor_id,
                        "temperature": temp,
                        "humidity": hum,
                        "timestamp": timestamp_ms
                    }
                else:
                    record = {
                        "sensor_id": sensor_id,
                        "temp_celsius": temp,
                        "humidity": hum,
                        "timestamp": timestamp_ms
                    }
                
                schema = schemas[version]
                schema_id = schema_ids[version]
                payload = serialize_avro(record, schema, schema_id)
                print(f"[VALID v{version}] Publishing sensor {sensor_id} (Temp: {temp}°C) to MQTT topic '{topic}'")
                
            client.publish(topic, payload)
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("Simulation stopped.")
    finally:
        client.loop_stop()
        client.disconnect()

if __name__ == "__main__":
    # Wait for dependencies
    print("Waiting for background services to start...")
    wait_for_port("kafka", 29092, timeout=120)
    wait_for_port("mqtt-broker", 1883, timeout=60)
    wait_for_schema_registry("http://schema-registry:8081", timeout=60)
    wait_for_connect("http://kafka-connect:8083/", timeout=120)
    print("All services are reachable. Initiating setup...")
    
    # 1. Create Topics
    create_kafka_topics("kafka:29092")
    
    # 2. Register schemas in registry
    schema_ids, schemas = register_schemas("http://schema-registry:8081")
    
    # 3. Create Kafka Connect MQTT source connector
    setup_connector("http://kafka-connect:8083/connectors", "http://schema-registry:8081")
    
    # 4. Start Simulator
    start_simulation("mqtt-broker", 1883, schema_ids, schemas)
