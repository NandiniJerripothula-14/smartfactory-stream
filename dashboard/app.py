import socket
import time
import json
import struct
import io
import uuid
import threading
from collections import deque
import requests
from flask import Flask, jsonify, render_template
from confluent_kafka import Consumer, Producer, KafkaError
from fastavro import schemaless_reader, parse_schema

app = Flask(__name__)

# In-memory storage for dashboard data
latest_states = {}
sensor_history = {i: deque(maxlen=20) for i in range(1, 51)}
dlq_messages = deque(maxlen=10)
dlq_count = 0
schema_counts = {"v1": 0, "v2": 0, "v3": 0}

data_lock = threading.Lock()

# Schema Registry dynamic cache
registry_url = "http://schema-registry:8081"
schema_cache = {}
version_cache = {}

def wait_for_port(host, port, timeout=60):
    start_time = time.time()
    while True:
        try:
            with socket.create_connection((host, port), timeout=2):
                print(f"Dashboard: Service {host}:{port} is available.")
                return True
        except (socket.timeout, ConnectionRefusedError):
            pass
        if time.time() - start_time > timeout:
            raise TimeoutError(f"Dashboard: Timeout waiting for service {host}:{port}")
        time.sleep(2)

def wait_for_schema_registry(url, timeout=60):
    start_time = time.time()
    while True:
        try:
            r = requests.get(f"{url}/subjects")
            if r.status_code == 200:
                print("Dashboard: Schema Registry is available.")
                return True
        except requests.exceptions.RequestException:
            pass
        if time.time() - start_time > timeout:
            raise TimeoutError("Dashboard: Timeout waiting for Schema Registry")
        time.sleep(2)

def get_schema(schema_id):
    if schema_id in schema_cache:
        return schema_cache[schema_id]
        
    try:
        r = requests.get(f"{registry_url}/schemas/ids/{schema_id}")
        r.raise_for_status()
        schema_json = r.json()["schema"]
        schema = parse_schema(json.loads(schema_json))
        schema_cache[schema_id] = schema
        return schema
    except Exception as e:
        print(f"Dashboard: Failed to fetch schema for ID {schema_id}: {e}")
        return None

def get_version_by_id(schema_id):
    if schema_id in version_cache:
        return version_cache[schema_id]
        
    try:
        r = requests.get(f"{registry_url}/schemas/ids/{schema_id}/versions")
        r.raise_for_status()
        res = r.json()
        if res:
            # Format: [{"subject": "raw-sensors-value", "version": 1}]
            version = res[0]["version"]
            version_cache[schema_id] = version
            return version
    except Exception as e:
        print(f"Dashboard: Failed to fetch version for schema ID {schema_id}: {e}")
    return 1  # Default fallback

def deserialize_message(payload):
    if not payload or len(payload) < 5:
        return None, None
        
    # Check Magic Byte
    if payload[0] != 0:
        return None, None
        
    try:
        schema_id = struct.unpack('>I', payload[1:5])[0]
        
        # Handle wrapped byte payloads due to AvroConverter double serialization
        if schema_id == 4:
            return deserialize_message(payload[5:])
            
        schema = get_schema(schema_id)
        if not schema:
            return None, None
            
        buf = io.BytesIO(payload[5:])
        record = schemaless_reader(buf, schema)
        return record, schema_id
    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"Dashboard: Error deserializing: {e}")
        return None, None

# --- BACKGROUND THREADS ---

def state_router_thread(bootstrap_servers):
    # Consumes new messages from raw-sensors and populates sensor-current-state
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': 'dashboard-state-router',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })
    consumer.subscribe(['raw-sensors'])
    
    producer = Producer({
        'bootstrap.servers': bootstrap_servers
    })
    
    print("Dashboard: State Router Thread started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Dashboard: Router error: {msg.error()}")
                continue
                
            payload = msg.value()
            record, schema_id = deserialize_message(payload)
            if record:
                sensor_id = record.get("sensor_id")
                if sensor_id is not None:
                    # Write to sensor-current-state using sensor_id as key
                    producer.produce(
                        'sensor-current-state',
                        key=str(sensor_id).encode('utf-8'),
                        value=payload
                    )
                    producer.flush()
    except Exception as e:
        print(f"Dashboard: State Router error: {e}")
    finally:
        consumer.close()

def history_consumer_thread(bootstrap_servers):
    # Consumes from raw-sensors from earliest to maintain history and schema version counts in memory
    consumer_id = f"dashboard-history-{uuid.uuid4()}"
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': consumer_id,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False  # Read-only consumer, no offsets commit needed
    })
    consumer.subscribe(['raw-sensors'])
    
    print("Dashboard: History and Schema tracker Thread started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                continue
                
            payload = msg.value()
            record, schema_id = deserialize_message(payload)
            if record:
                sensor_id = record.get("sensor_id")
                version = get_version_by_id(schema_id)
                version_str = f"v{version}"
                
                with data_lock:
                    if sensor_id in sensor_history:
                        # Append metadata fields for display
                        record_display = record.copy()
                        record_display["schema_version"] = version_str
                        sensor_history[sensor_id].append(record_display)
                    if version_str in schema_counts:
                        schema_counts[version_str] += 1
    except Exception as e:
        print(f"Dashboard: History consumer error: {e}")
    finally:
        consumer.close()

def current_state_consumer_thread(bootstrap_servers):
    # Consumes from sensor-current-state from earliest to maintain current state of all sensors
    consumer_id = f"dashboard-current-state-{uuid.uuid4()}"
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': consumer_id,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    })
    consumer.subscribe(['sensor-current-state'])
    
    print("Dashboard: Current State Grid Thread started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                continue
                
            payload = msg.value()
            record, schema_id = deserialize_message(payload)
            if record:
                sensor_id = record.get("sensor_id")
                version = get_version_by_id(schema_id)
                version_str = f"v{version}"
                
                with data_lock:
                    record_display = record.copy()
                    record_display["schema_version"] = version_str
                    latest_states[sensor_id] = record_display
    except Exception as e:
        print(f"Dashboard: Current state consumer error: {e}")
    finally:
        consumer.close()

def dlq_consumer_thread(bootstrap_servers):
    global dlq_count
    # Consumes from sensor-dlq from earliest to populate dashboard Isolated Error logs and counts
    consumer_id = f"dashboard-dlq-{uuid.uuid4()}"
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': consumer_id,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    })
    consumer.subscribe(['sensor-dlq'])
    
    print("Dashboard: DLQ Monitor Thread started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                continue
                
            headers = msg.headers()
            header_dict = {}
            if headers:
                for k, v in headers:
                    header_dict[k] = v.decode('utf-8', errors='ignore')
                    
            payload_bytes = msg.value()
            payload_str = ""
            try:
                payload_str = payload_bytes.decode('utf-8')
            except Exception:
                payload_str = str(payload_bytes)
                
            err_msg = header_dict.get("__connect.errors.exception.message", "Deserialization error")
            connector = header_dict.get("__connect.errors.connector.name", "MQTT-Source")
            
            with data_lock:
                dlq_count += 1
                dlq_messages.append({
                    "timestamp": int(time.time() * 1000),
                    "error_message": err_msg,
                    "connector": connector,
                    "payload": payload_str
                })
    except Exception as e:
        print(f"Dashboard: DLQ consumer error: {e}")
    finally:
        consumer.close()

# --- WEB ENDPOINTS ---

@app.route('/')
def index():
    return render_template("index.html")

@app.route('/api/sensors')
def get_sensors():
    with data_lock:
        res = []
        for i in range(1, 51):
            if i in latest_states:
                res.append(latest_states[i])
            else:
                res.append({
                    "sensor_id": i,
                    "temperature": None,
                    "humidity": None,
                    "timestamp": None,
                    "schema_version": None
                })
        return jsonify(res)

@app.route('/api/sensors/<int:sensor_id>/history')
def get_sensor_history(sensor_id):
    with data_lock:
        history = list(sensor_history.get(sensor_id, []))
        # Flask jsonifies deques correctly if converted to list
        return jsonify(history)

@app.route('/api/dlq')
def get_dlq():
    with data_lock:
        return jsonify({
            "total_count": dlq_count,
            "recent": list(dlq_messages)
        })

@app.route('/api/schemas')
def get_schemas():
    with data_lock:
        return jsonify(schema_counts)

if __name__ == "__main__":
    bootstrap = "kafka:29092"
    
    print("Dashboard: Waiting for Kafka and Schema Registry...")
    wait_for_port("kafka", 29092, timeout=120)
    wait_for_schema_registry("http://schema-registry:8081", timeout=60)
    print("Dashboard: Background services available, starting consumer threads...")
    
    # Start all background consumer threads
    t_router = threading.Thread(target=state_router_thread, args=(bootstrap,), daemon=True)
    t_history = threading.Thread(target=history_consumer_thread, args=(bootstrap,), daemon=True)
    t_state = threading.Thread(target=current_state_consumer_thread, args=(bootstrap,), daemon=True)
    t_dlq = threading.Thread(target=dlq_consumer_thread, args=(bootstrap,), daemon=True)
    
    t_router.start()
    t_history.start()
    t_state.start()
    t_dlq.start()
    
    print("Dashboard: Starting web app on port 5000...")
    app.run(host="0.0.0.0", port=5000, debug=False)
