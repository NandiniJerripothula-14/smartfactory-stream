import time
import socket
import json
import struct
import io
import requests
from confluent_kafka import Consumer, Producer, KafkaException
from fastavro import schemaless_writer, parse_schema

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
            # Try to list subjects as health check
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

def get_v1_schema_info(registry_url):
    subject = "raw-sensors-value"
    # Keep retrying until Schema Registry has the schema
    while True:
        try:
            r = requests.get(f"{registry_url}/subjects/{subject}/versions/1")
            if r.status_code == 200:
                res = r.json()
                schema_id = res["id"]
                schema_str = res["schema"]
                print(f"Fetched Schema v1 from registry. ID: {schema_id}")
                return schema_id, parse_schema(json.loads(schema_str))
        except Exception as e:
            print(f"Error fetching schema v1, retrying: {e}")
        time.sleep(2)

def serialize_avro(record, schema, schema_id):
    buf = io.BytesIO()
    buf.write(b'\x00')
    buf.write(struct.pack('>I', schema_id))
    schemaless_writer(buf, schema, record)
    return buf.getvalue()

def process_dlq(bootstrap_servers, registry_url):
    # Get schema v1 info for recovery serialization
    v1_schema_id, v1_schema = get_v1_schema_info(registry_url)
    
    # Initialize Kafka Consumer
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': 'dlq-processor-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })
    consumer.subscribe(['sensor-dlq'])
    
    # Initialize Kafka Producer
    producer = Producer({
        'bootstrap.servers': bootstrap_servers
    })
    
    try:
        with open("/tmp/healthy", "w") as f:
            f.write("healthy")
        print("DLQ Processor healthcheck file created at /tmp/healthy")
    except Exception as e:
        print(f"Failed to create healthcheck file: {e}")
        
    print("DLQ Processor is running, listening for malformed messages...")
    
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
                
            payload_bytes = msg.value()
            headers = msg.headers()
            
            # 1. Parse headers to log error details
            header_dict = {}
            if headers:
                for k, v in headers:
                    header_dict[k] = v.decode('utf-8', errors='ignore')
            
            err_msg = header_dict.get("__connect.errors.exception.message", "N/A")
            orig_topic = header_dict.get("__connect.errors.topic", "N/A")
            orig_partition = header_dict.get("__connect.errors.partition", "N/A")
            orig_offset = header_dict.get("__connect.errors.offset", "N/A")
            
            print("=" * 60)
            print(f"[DLQ TRIGGERED] Malformed payload received on DLQ")
            print(f"  Original Topic: {orig_topic} | Partition: {orig_partition} | Offset: {orig_offset}")
            print(f"  Error Message: {err_msg}")
            
            # Try to decode payload
            payload_str = ""
            try:
                payload_str = payload_bytes.decode('utf-8')
                print(f"  Raw Payload: {payload_str}")
            except Exception:
                print(f"  Raw Payload (Bytes): {payload_bytes}")
                
            # 2. Attempt Recovery
            recovered = False
            if payload_str:
                try:
                    data = json.loads(payload_str)
                    sensor_id = data.get("sensor_id")
                    
                    # We accept 'temperature' or 'temp_celsius'
                    temp = data.get("temperature")
                    if temp is None:
                        temp = data.get("temp_celsius")
                        
                    if sensor_id is not None and temp is not None:
                        # Success: we have enough data to rebuild a valid v1 record
                        timestamp = data.get("timestamp", int(time.time() * 1000))
                        record = {
                            "sensor_id": int(sensor_id),
                            "temperature": float(temp),
                            "timestamp": int(timestamp)
                        }
                        
                        # Serialize to v1 Avro and produce to raw-sensors
                        recovered_bytes = serialize_avro(record, v1_schema, v1_schema_id)
                        producer.produce('raw-sensors', value=recovered_bytes)
                        producer.flush()
                        
                        print(f"  [RECOVERY SUCCESS] Reconstructed record: {record}")
                        print(f"  --> Republished corrected Avro payload to 'raw-sensors' topic.")
                        recovered = True
                except json.JSONDecodeError:
                    pass
                except Exception as e:
                    print(f"  Error during recovery logic: {e}")
                    
            if not recovered:
                print(f"  [RECOVERY FAILED] Payload could not be reconstructed into a valid SensorReading record.")
            print("=" * 60)
            
    except KeyboardInterrupt:
        print("Stopping DLQ Processor...")
    finally:
        consumer.close()

if __name__ == "__main__":
    print("Starting DLQ Processor service...")
    wait_for_port("kafka", 29092, timeout=120)
    wait_for_schema_registry("http://schema-registry:8081", timeout=60)
    
    process_dlq("kafka:29092", "http://schema-registry:8081")
