from fastapi import FastAPI, WebSocket
import asyncio, time, random, json
import psutil
import threading
import paho.mqtt.client as mqtt
from collections import deque
from datetime import datetime
import pytz

app = FastAPI()

# =====================
# STATE
# =====================
iot_data = []
cluster = {}  # node metrics
logs = []

node_throughput = {}
node_latency = {}

LOCAL_TZ = pytz.timezone("Europe/Zagreb")

def log(msg):
    ts = datetime.now(LOCAL_TZ).strftime('%H:%M:%S')
    logs.append(f"{ts} | {msg}")
    if len(logs) > 300:
        logs.pop(0)

# =====================
# MQTT SIMULATION
# =====================
MQTT_BROKER = "localhost"  # promijeni na IP leadera ako je cluster
MQTT_TOPIC = "iot/sensors"

def mqtt_loop():
    client = mqtt.Client()
    client.connect(MQTT_BROKER, 1883, 60)
    while True:
        payload = {
            "temperature": round(random.uniform(20, 30), 2),
            "humidity": round(random.uniform(30, 70), 2),
            "ts": time.time()
        }
        client.publish(MQTT_TOPIC, json.dumps(payload))
        log(f"MQTT publish {payload}")
        time.sleep(4)

def on_message(client, userdata, msg):
    data = json.loads(msg.payload.decode())
    iot_data.append(data)
    if len(iot_data) > 100:
        iot_data.pop(0)
    log(f"MQTT recv {data}")

def mqtt_subscribe():
    client = mqtt.Client()
    client.on_message = on_message
    client.connect(MQTT_BROKER, 1883, 60)
    client.subscribe(MQTT_TOPIC)
    client.loop_forever()

# =====================
# CLUSTER METRICS
# =====================
def update_cluster():
    while True:
        now = time.time()
        # Real node
        cluster["node-0"] = {
            "cpu": psutil.cpu_percent(),
            "ram": psutil.virtual_memory().percent,
            "disk": psutil.disk_usage("/").percent
        }
        node_name = "node-0"
        # Simulated latency & throughput for real node
        latency_ms = random.uniform(10,50)
        if node_name not in node_throughput:
            node_throughput[node_name] = deque()
        node_throughput[node_name].append(now)
        while node_throughput[node_name] and now - node_throughput[node_name][0] > 10:
            node_throughput[node_name].popleft()
        throughput_val = len(node_throughput[node_name]) / 10
        node_latency[node_name] = latency_ms
        cluster[node_name]["latency"] = round(latency_ms,1)
        cluster[node_name]["throughput"] = round(throughput_val,1)

        # Simulated nodes
        for n in ["node-1","node-2"]:
            cluster[n] = {
                "cpu": round(random.uniform(10,70),1),
                "ram": round(random.uniform(20,80),1),
                "disk": round(random.uniform(30,90),1),
                "latency": round(random.uniform(10,100),1),
                "throughput": round(random.uniform(1,5),1)
            }

        time.sleep(4)

# =====================
# WEBSOCKET
# =====================
@app.websocket("/ws")
async def ws(ws: WebSocket):
    await ws.accept()
    log("WebSocket connected")
    while True:
        try:
            await ws.send_json({
                "iot": iot_data[-30:],
                "cluster": cluster,
                "logs": logs
            })
        except Exception as e:
            log(f"WebSocket disconnected: {e}")
            break
        await asyncio.sleep(1)

# =====================
# STARTUP THREADS
# =====================
@app.on_event("startup")
def start_background():
    threading.Thread(target=mqtt_loop, daemon=True).start()
    threading.Thread(target=mqtt_subscribe, daemon=True).start()
    threading.Thread(target=update_cluster, daemon=True).start()
