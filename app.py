import csv
import io
import json
import random
import sqlite3
import threading
import time
from datetime import datetime
from flask import Flask, Response, jsonify, render_template, request
import paho.mqtt.client as mqtt

# =========================================================================
# CONFIGURATION
# =========================================================================
BROKER    = "broker.hivemq.com"
PORT      = 1883
PUB_TOPIC = "smartpavement/HUB01/telemetry"
ACK_TOPIC = "smartpavement/HUB01/confirm"
CMD_TOPIC = "smartpavement/HUB01/command"
DB_FILE   = "smart_pavement.db"

# 2 Physical LoRa Nodes -> 5 Total Localities
NODE_CONFIG = {
    1: {
        "name": "Node 01",
        "localities": [
            {"index": 1, "code": "1A", "label": "Locality 1A"},
            {"index": 2, "code": "1B", "label": "Locality 1B"},
            {"index": 3, "code": "1C", "label": "Locality 1C"},
        ],
    },
    2: {
        "name": "Node 02",
        "localities": [
            {"index": 1, "code": "2A", "label": "Locality 2A"},
            {"index": 2, "code": "2B", "label": "Locality 2B"},
        ],
    },
}

# Calibration: 100 ADC = 1.0 cm (700 ADC = 7.0 cm Flood, 400 ADC = 4.0 cm Recovery)
CM_PER_ADC = 0.01

app = Flask(__name__)
mqtt_connected = False
sim_seq_counters = {1: 100, 2: 100}

# =========================================================================
# CONVERSION HELPERS
# =========================================================================
def adc_to_cm(adc_val):
    return round(max(0.0, float(adc_val) * CM_PER_ADC), 2)

def rssi_to_quality_pct(rssi_dbm):
    """Maps 433 MHz LoRa RSSI (-135 dBm to -55 dBm) to an intuitive 0-100% scale."""
    pct = ((float(rssi_dbm) - (-135.0)) / 80.0) * 100.0
    return int(max(0, min(100, round(pct))))

def quality_label(pct):
    if pct >= 80:
        return "Excellent"
    if pct >= 55:
        return "Good"
    if pct >= 35:
        return "Fair"
    return "Weak"

# =========================================================================
# DATABASE SETUP & AUTOMATIC SCHEMA MIGRATION
# =========================================================================
def get_db():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS telemetry (
            record_id   TEXT PRIMARY KEY,
            hub_id      TEXT,
            node_id     INTEGER,
            seq         INTEGER,
            water1      INTEGER,
            water2      INTEGER,
            water3      INTEGER DEFAULT 0,
            battery     INTEGER,
            cmd1        INTEGER,
            cmd2        INTEGER,
            cmd3        INTEGER DEFAULT 0,
            rssi        INTEGER,
            ts          INTEGER,
            received_at REAL
        )
    """)

    # Safely migrate existing smart_pavement.db if created with older 2-sensor schema
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(telemetry)").fetchall()}
    if "water3" not in cols:
        conn.execute("ALTER TABLE telemetry ADD COLUMN water3 INTEGER DEFAULT 0")
    if "cmd3" not in cols:
        conn.execute("ALTER TABLE telemetry ADD COLUMN cmd3 INTEGER DEFAULT 0")

    conn.commit()
    conn.close()

init_db()

def save_record(data):
    rec_id = data["id"]
    node_id = int(data["node"])
    conn = get_db()
    conn.execute("""
        INSERT OR IGNORE INTO telemetry
        (record_id, hub_id, node_id, seq, water1, water2, water3, battery, cmd1, cmd2, cmd3, rssi, ts, received_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        rec_id,
        data.get("hub", "HUB01"),
        node_id,
        int(data["seq"]),
        int(data.get("w1", 0)),
        int(data.get("w2", 0)),
        int(data.get("w3", 0)) if node_id == 1 else 0,
        int(data.get("batt", 0)),
        int(data.get("cmd1", 0)),
        int(data.get("cmd2", 0)),
        int(data.get("cmd3", 0)) if node_id == 1 else 0,
        int(data.get("rssi", -75)),
        int(data.get("ts", time.time())),
        time.time()
    ))
    conn.commit()
    conn.close()

# =========================================================================
# MQTT BACKGROUND WORKER
# =========================================================================
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

def on_connect(client, userdata, flags, reason_code, properties=None):
    global mqtt_connected
    mqtt_connected = True
    print(f"[MQTT] Connected to {BROKER} | Subscribed to {PUB_TOPIC}")
    client.subscribe(PUB_TOPIC)

def on_disconnect(client, userdata, disconnect_flags, reason_code, properties=None):
    global mqtt_connected
    mqtt_connected = False
    print("[MQTT] Disconnected — attempting reconnect...")

def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
        save_record(data)
        client.publish(ACK_TOPIC, data["id"])
        print(f"[Saved & Confirmed] {data['id']} | Node 0{data['node']} | W1={adc_to_cm(data.get('w1', 0))} cm")
    except Exception as e:
        print(f"[MQTT Error] {e}")

def start_mqtt():
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    while True:
        try:
            mqtt_client.connect(BROKER, PORT, 60)
            mqtt_client.loop_forever()
        except Exception as e:
            print(f"[MQTT Retry in 5s] {e}")
            time.sleep(5)

threading.Thread(target=start_mqtt, daemon=True).start()

# =========================================================================
# WEB ROUTES & API ENDPOINTS
# =========================================================================
@app.route("/")
def dashboard():
    return render_template("index.html")

@app.route("/api/data")
def get_data():
    conn = get_db()
    rows = conn.execute(
        "SELECT * FROM telemetry WHERE node_id IN (1, 2) ORDER BY received_at DESC LIMIT 40"
    ).fetchall()

    latest_nodes_raw = conn.execute("""
        SELECT t1.* FROM telemetry t1
        INNER JOIN (
            SELECT node_id, MAX(received_at) AS max_time
            FROM telemetry
            WHERE node_id IN (1, 2)
            GROUP BY node_id
        ) t2 ON t1.node_id = t2.node_id AND t1.received_at = t2.max_time
        ORDER BY t1.node_id ASC
    """).fetchall()

    # Chronological history (last 18 packets per node) for all 5 localities & 2 RF links
    locality_series = {"1A": [], "1B": [], "1C": [], "2A": [], "2B": []}
    rf_series = {"1": [], "2": []}
    max_series_len = 0

    for nid in (1, 2):
        n_rows = conn.execute(
            "SELECT * FROM telemetry WHERE node_id = ? ORDER BY received_at DESC LIMIT 18",
            (nid,)
        ).fetchall()
        n_rows = list(reversed(n_rows))
        if len(n_rows) > max_series_len:
            max_series_len = len(n_rows)

        for r in n_rows:
            rf_series[str(nid)].append({
                "seq": r["seq"],
                "rssi": r["rssi"],
                "signal_pct": rssi_to_quality_pct(r["rssi"]),
                "time_str": datetime.fromtimestamp(r["received_at"]).strftime("%H:%M:%S")
            })
            if nid == 1:
                locality_series["1A"].append(adc_to_cm(r["water1"]))
                locality_series["1B"].append(adc_to_cm(r["water2"]))
                locality_series["1C"].append(adc_to_cm(r["water3"]))
            else:
                locality_series["2A"].append(adc_to_cm(r["water1"]))
                locality_series["2B"].append(adc_to_cm(r["water2"]))

    total_count = conn.execute(
        "SELECT COUNT(*) AS cnt FROM telemetry WHERE node_id IN (1, 2)"
    ).fetchone()["cnt"]
    conn.close()

    now = time.time()
    node_map = {n["node_id"]: n for n in latest_nodes_raw}
    node_list = []
    online_nodes = 0
    active_localities = 0
    rssi_values = []

    for nid in (1, 2):
        cfg = NODE_CONFIG[nid]
        n = node_map.get(nid)

        if not n:
            locs = [
                {
                    "index": loc["index"],
                    "code": loc["code"],
                    "label": loc["label"],
                    "water_cm": 0.0,
                    "cmd": 0
                }
                for loc in cfg["localities"]
            ]
            node_list.append({
                "node_id": nid,
                "name": cfg["name"],
                "locality_count": len(locs),
                "has_data": False,
                "seq": 0,
                "battery": 0,
                "rssi": 0,
                "signal_pct": 0,
                "signal_label": "No Link",
                "status": "IDLE",
                "age_sec": 0,
                "localities": locs
            })
            continue

        age = now - n["received_at"]
        status = "ONLINE" if age <= 8 else ("WARNING" if age <= 20 else "OFFLINE")
        if status == "ONLINE":
            online_nodes += 1

        sig_pct = rssi_to_quality_pct(n["rssi"])
        rssi_values.append(n["rssi"])

        water_fields = [n["water1"], n["water2"], n["water3"]]
        cmd_fields   = [n["cmd1"],   n["cmd2"],   n["cmd3"]]

        locs = []
        for idx, loc in enumerate(cfg["localities"]):
            c_val = int(cmd_fields[idx])
            if c_val == 1:
                active_localities += 1
            locs.append({
                "index": loc["index"],
                "code": loc["code"],
                "label": loc["label"],
                "water_cm": adc_to_cm(water_fields[idx]),
                "cmd": c_val
            })

        node_list.append({
            "node_id": nid,
            "name": cfg["name"],
            "locality_count": len(locs),
            "has_data": True,
            "seq": n["seq"],
            "battery": n["battery"],
            "rssi": n["rssi"],
            "signal_pct": sig_pct,
            "signal_label": quality_label(sig_pct),
            "status": status,
            "age_sec": round(age, 1),
            "localities": locs
        })

    avg_rssi = round(sum(rssi_values) / len(rssi_values), 1) if rssi_values else None
    avg_signal_pct = rssi_to_quality_pct(avg_rssi) if avg_rssi is not None else None
    avg_signal_label = quality_label(avg_signal_pct) if avg_signal_pct is not None else "No Link"
    drainage_rate = active_localities * 95  # ~90-100 mm/hr per actuated locality

    logs_out = []
    for r in rows:
        nid = r["node_id"]
        sig_pct = rssi_to_quality_pct(r["rssi"])
        active_cmds = [r["cmd1"], r["cmd2"]] + ([r["cmd3"]] if nid == 1 else [])
        if 1 in active_cmds:
            agg_cmd = 1
        elif 2 in active_cmds:
            agg_cmd = 2
        else:
            agg_cmd = 0

        logs_out.append({
            "record_id": r["record_id"],
            "node_id": nid,
            "seq": r["seq"],
            "loc_a_cm": adc_to_cm(r["water1"]),
            "loc_b_cm": adc_to_cm(r["water2"]),
            "loc_c_cm": adc_to_cm(r["water3"]) if nid == 1 else None,
            "agg_cmd": agg_cmd,
            "rssi": r["rssi"],
            "signal_pct": sig_pct,
            "battery": r["battery"],
            "time_str": datetime.fromtimestamp(r["received_at"]).strftime("%H:%M:%S")
        })

    return jsonify({
        "mqtt_connected": mqtt_connected,
        "total_records": total_count,
        "stats": {
            "online_nodes": online_nodes,
            "total_nodes": 2,
            "active_localities": active_localities,
            "total_localities": 5,
            "avg_rssi": avg_rssi,
            "avg_signal_pct": avg_signal_pct,
            "avg_signal_label": avg_signal_label,
            "drainage_rate": drainage_rate
        },
        "nodes": node_list,
        "locality_series": locality_series,
        "rf_series": rf_series,
        "series_length": max_series_len,
        "logs": logs_out
    })

@app.route("/api/command", methods=["POST"])
def send_command():
    body = request.json
    node_id = int(body["node_id"])
    cmd = int(body["cmd"])
    locality = int(body.get("locality", 0))  # 0 = all localities on node, 1/2/3 = specific locality
    payload = json.dumps({"node": node_id, "locality": locality, "cmd": cmd})
    mqtt_client.publish(CMD_TOPIC, payload)
    target = f"Locality {locality}" if locality else "All Localities"
    print(f"[Web Override] Sent Cmd {cmd} to Node 0{node_id} ({target})")
    return jsonify({"status": "sent", "node": node_id, "locality": locality, "cmd": cmd})

@app.route("/api/simulate", methods=["POST"])
def simulate_packet():
    """Simulates synchronized packets for Node 01 (3 localities) and Node 02 (2 localities)."""
    body = request.json or {}
    mode = body.get("mode", "normal")

    def sample_reading(m):
        if m == "flood":
            return random.randint(730, 960), 1
        if m == "recovery":
            return random.randint(120, 330), 2
        return random.randint(210, 510), 0

    for nid in (1, 2):
        sim_seq_counters[nid] += 1
        seq = sim_seq_counters[nid]

        w1, c1 = sample_reading(mode)
        w2, c2 = sample_reading(mode)
        w3, c3 = sample_reading(mode) if nid == 1 else (0, 0)

        data = {
            "id": f"HUB01_N0{nid}_{seq}",
            "hub": "HUB01",
            "node": nid,
            "seq": seq,
            "w1": w1,
            "w2": w2,
            "w3": w3,
            "batt": random.randint(78, 97),
            "cmd1": c1,
            "cmd2": c2,
            "cmd3": c3,
            "rssi": random.randint(-90, -64) if nid == 1 else random.randint(-96, -68),
            "ts": int(time.time())
        }
        save_record(data)

    return jsonify({"status": "simulated", "mode": mode})

@app.route("/api/export")
def export_csv():
    conn = get_db()
    rows = conn.execute(
        "SELECT * FROM telemetry WHERE node_id IN (1, 2) ORDER BY received_at DESC"
    ).fetchall()
    conn.close()

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "record_id", "hub_id", "node_id", "seq",
        "loc_a_cm", "loc_b_cm", "loc_c_cm",
        "cmd1", "cmd2", "cmd3",
        "battery_pct", "rssi_dbm", "signal_quality_pct", "timestamp"
    ])
    for r in rows:
        nid = r["node_id"]
        writer.writerow([
            r["record_id"], r["hub_id"], nid, r["seq"],
            adc_to_cm(r["water1"]),
            adc_to_cm(r["water2"]),
            adc_to_cm(r["water3"]) if nid == 1 else "",
            r["cmd1"], r["cmd2"], r["cmd3"] if nid == 1 else "",
            r["battery"], r["rssi"], rssi_to_quality_pct(r["rssi"]), r["ts"]
        ])

    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=smart_pavement_2node_telemetry.csv"}
    )

@app.route("/api/clear", methods=["POST"])
def clear_db():
    conn = get_db()
    conn.execute("DELETE FROM telemetry")
    conn.commit()
    conn.close()
    sim_seq_counters[1] = 100
    sim_seq_counters[2] = 100
    return jsonify({"status": "cleared"})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=False)