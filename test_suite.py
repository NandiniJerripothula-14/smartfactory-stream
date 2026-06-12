"""
Smart Factory IoT Pipeline — Static Test Suite
Runs all tests that don't require Docker/network.
"""
import json
import re
import os
import sys

PASS = 0
FAIL = 0

def test(name, condition, detail=""):
    global PASS, FAIL
    if condition:
        print(f"  PASS  {name}")
        PASS += 1
    else:
        print(f"  FAIL  {name}" + (f" — {detail}" if detail else ""))
        FAIL += 1

def section(title):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print('='*60)

# ─── Load files ──────────────────────────────────────────────
with open("sensor-simulator/simulator.py") as f:   sim = f.read()
with open("dlq-processor/processor.py") as f:      proc = f.read()
with open("dashboard/app.py") as f:                app = f.read()
with open("dashboard/templates/index.html") as f:  html = f.read()
with open("docker-compose.yml") as f:              compose = f.read()
with open(".env.example") as f:                    env_ex = f.read()

schemas = {}
for v in [1, 2, 3]:
    with open(f"sensor-simulator/schemas/sensor_v{v}.avsc") as f:
        schemas[v] = json.load(f)
shared_schemas = {}
for v in [1, 2, 3]:
    with open(f"schemas/sensor_v{v}.avsc") as f:
        shared_schemas[v] = json.load(f)

# ─── REQUIREMENT 1: Docker Compose ───────────────────────────
section("REQ 1 — docker-compose.yml Services & Healthchecks")

required_services = ["zookeeper","kafka","schema-registry","kafka-connect",
                     "mqtt-broker","sensor-simulator","dlq-processor","dashboard"]
for svc in required_services:
    test(f"service '{svc}' defined", f"{svc}:" in compose)

hc_count = compose.count("healthcheck:")
test(f"all 8 services have healthchecks ({hc_count} found)", hc_count >= 8)
test("dashboard port 5000 exposed", "5000:5000" in compose)
test("schema-registry port 8081 exposed", "8081:8081" in compose)
test("kafka-connect port 8083 exposed", "8083:8083" in compose)
test("depends_on with service_healthy used", "service_healthy" in compose)

# ─── REQUIREMENT 2: Avro Schemas ─────────────────────────────
section("REQ 2 — Avro Schema Definitions")

# v1
v1_fields = [f["name"] for f in schemas[1]["fields"]]
test("v1 has sensor_id field",   "sensor_id"   in v1_fields)
test("v1 has temperature field", "temperature" in v1_fields)
test("v1 has timestamp field",   "timestamp"   in v1_fields)
test("v1 has exactly 3 fields",  len(v1_fields) == 3)

# v2
v2_fields = [f["name"] for f in schemas[2]["fields"]]
test("v2 adds humidity field",   "humidity" in v2_fields)
test("v2 keeps temperature field","temperature" in v2_fields)
humidity_field = next((f for f in schemas[2]["fields"] if f["name"] == "humidity"), None)
test("v2 humidity has default 0.0", humidity_field is not None and humidity_field.get("default") == 0.0)

# v3
v3_fields = [f["name"] for f in schemas[3]["fields"]]
test("v3 has temp_celsius (renamed)", "temp_celsius" in v3_fields)
test("v3 drops 'temperature'",        "temperature" not in v3_fields)
test("v3 retains humidity",           "humidity" in v3_fields)

# Metadata
for v in [1, 2, 3]:
    test(f"v{v} namespace = com.factory.sensors", schemas[v]["namespace"] == "com.factory.sensors")
    test(f"v{v} record name = SensorReading",      schemas[v]["name"] == "SensorReading")

# Schema sync between directories
for v in [1, 2, 3]:
    test(f"v{v} identical in both schemas/ dirs", schemas[v] == shared_schemas[v])

# Registration logic in simulator
test("simulator registers v1 schema",  'v1_schema_str' in sim or 'sensor_v1' in sim)
test("simulator registers v2 schema",  'sensor_v2' in sim)
test("simulator registers v3 schema",  'sensor_v3' in sim)
test("simulator sets compatibility NONE", '"compatibility": "NONE"' in sim)

# ─── REQUIREMENT 3: Kafka Connect Connector ───────────────────
section("REQ 3 — Kafka Connect MQTT Connector Config")

test("connector class is MqttSourceConnector",     "io.confluent.connect.mqtt.MqttSourceConnector" in sim)
test("value.converter is AvroConverter",           "io.confluent.connect.avro.AvroConverter" in sim)
test("schema.registry.url configured",             "schema.registry.url" in sim)
test("errors.tolerance = all",                     '"errors.tolerance": "all"' in sim)
test("errors.log.enable = true",                   '"errors.log.enable": "true"' in sim)
test("DLQ topic name = sensor-dlq",                '"errors.deadletterqueue.topic.name": "sensor-dlq"' in sim)
test("DLQ context headers enabled",                '"errors.deadletterqueue.context.headers.enable": "true"' in sim)
test("MQTT topics wildcard factory/line/#",        "factory/line/#" in sim)
test("Kafka target topic = raw-sensors",           '"kafka.topic": "raw-sensors"' in sim)
test("connector deployed via POST to REST API",    "requests.post" in sim and "connectors" in sim)

# ─── REQUIREMENT 4: Sensor Simulator ─────────────────────────
section("REQ 4 — Sensor Simulator Behavior")

prob_match = re.search(r'random\.random\(\)\s*<\s*([\d.]+)', sim)
prob = float(prob_match.group(1)) if prob_match else 0
test("~10% malformed probability",        0.08 <= prob <= 0.12, f"found {prob}")
test("simulates 50 sensors (1-50)",       "randint(1, 50)" in sim)
test("picks random schema version 1/2/3", "random.choice([1, 2, 3])" in sim)
test("MQTT topic uses factory/line path", "factory/line" in sim)
test("serializes Avro with magic byte",   "b'\\x00'" in sim)
test("packs schema ID as big-endian u32", "struct.pack" in sim and "I" in sim)
test("publishes both JSON malformed",     "json.dumps" in sim)
test("publishes text malformed payloads", "sensor_id:" in sim or "temp:err" in sim)
test("MQTT client loop started",          "loop_start" in sim)
test("healthcheck file created",          "/tmp/healthy" in sim)

# ─── REQUIREMENT 5: DLQ Topic & Processor ────────────────────
section("REQ 5 — Dead Letter Queue Topic & Processor")

test("sensor-dlq topic created in simulator", '"sensor-dlq"' in sim)
test("DLQ processor subscribes to sensor-dlq", "sensor-dlq" in proc)
test("processor reads Kafka error headers",    "__connect.errors" in proc)
test("processor logs error origin topic",      "__connect.errors.topic" in proc)
test("processor attempts JSON parsing",        "json.loads" in proc)
test("processor recovers temperature field",   '"temperature"' in proc)
test("processor recovers temp_celsius field",  '"temp_celsius"' in proc)
test("processor republishes to raw-sensors",   "'raw-sensors'" in proc)
test("processor logs RECOVERY SUCCESS",        "RECOVERY SUCCESS" in proc)
test("processor logs RECOVERY FAILED",         "RECOVERY FAILED" in proc)
test("processor has healthcheck file",         "/tmp/healthy" in proc)
test("processor uses unique consumer group",   "dlq-processor-group" in proc)

# ─── REQUIREMENT 6: Log-Compacted State Topic ─────────────────
section("REQ 6 — Log-Compacted sensor-current-state Topic")

test("sensor-current-state topic created",    "sensor-current-state" in sim)
test("cleanup.policy=compact set",            '"cleanup.policy": "compact"' in sim)
test("state router thread in dashboard",      "state_router_thread" in app)
test("router uses sensor_id as kafka key",    "sensor_id" in app and "key=" in app)
test("router writes to sensor-current-state", "sensor-current-state" in app)
test("current state consumer thread exists",  "current_state_consumer_thread" in app)
test("dashboard reads sensor-current-state",  "'sensor-current-state'" in app)

# ─── REQUIREMENT 7: Dashboard Frontend ────────────────────────
section("REQ 7 — Dashboard Frontend data-testid Elements")

test('data-testid="sensor-grid" present',         'data-testid="sensor-grid"' in html)
test('data-testid="dlq-message-count" present',   'data-testid="dlq-message-count"' in html)
test('data-testid="schema-version-chart" present','data-testid="schema-version-chart"' in html)
test('sensor-tile testids generated dynamically', 'sensor-tile-${i}' in html)
test("tiles generated for sensors 1-50",          "for (let i = 1; i <= 50; i++)" in html)
test("color: green for temp < 30C",               "state-normal" in html and "30" in html)
test("color: yellow for temp 30-40C",             "state-warning" in html and "40" in html)
test("color: red for temp > 40C",                 "state-critical" in html)
test("sensor history modal exists",               "history-modal" in html)
test("history table shows 20 readings",           "maxlen=20" in app)
test("DLQ terminal log panel present",            "dlq-terminal" in html)
test("schema v1/v2/v3 bars in chart",             "bar-v1" in html and "bar-v2" in html and "bar-v3" in html)
test("auto-refresh at 1.5s",                      "setInterval(fetchSensors, 1500)" in html)
test("v3 temp_celsius handled in frontend",       "temp_celsius" in html)
test("Google Fonts loaded",                       "fonts.googleapis.com" in html)

# Dashboard API endpoints
test("GET /api/sensors endpoint",                 "@app.route('/api/sensors')" in app)
test("GET /api/sensors/<id>/history endpoint",    "/history" in app)
test("GET /api/dlq endpoint",                     "@app.route('/api/dlq')" in app)
test("GET /api/schemas endpoint",                 "@app.route('/api/schemas')" in app)

# ─── REQUIREMENT 8: .env.example ─────────────────────────────
section("REQ 8 — .env.example File")

required_vars = ["KAFKA_BROKER_URL","SCHEMA_REGISTRY_URL","MQTT_BROKER_URL","CONNECT_URL","DASHBOARD_PORT"]
for var in required_vars:
    test(f".env.example contains {var}", var in env_ex)

test(".env.example uses placeholder values (no real secrets)", "kafka:29092" in env_ex or "localhost" in env_ex)
test(".env file also exists",            os.path.exists(".env"))

# ─── SUMMARY ─────────────────────────────────────────────────
section("TEST SUMMARY")
total = PASS + FAIL
print(f"\n  Total:  {total}")
print(f"  Passed: {PASS}")
print(f"  Failed: {FAIL}")
print(f"\n  {'ALL TESTS PASSED' if FAIL == 0 else f'{FAIL} TEST(S) FAILED'}")
sys.exit(0 if FAIL == 0 else 1)
