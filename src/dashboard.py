#!/opt/rca/venv/bin/python3
"""Tiny web dashboard: shows incidents from Kafka topic 'root-causes'.  http://<server>:5000"""
import json
import os
import threading
from flask import Flask, jsonify
from kafka import KafkaConsumer

BOOT = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
incidents = []


def consume():
    c = KafkaConsumer("root-causes", bootstrap_servers=BOOT, auto_offset_reset="earliest",
                      value_deserializer=lambda b: json.loads(b))
    for m in c:
        incidents.insert(0, m.value)
        del incidents[200:]


threading.Thread(target=consume, daemon=True).start()
app = Flask(__name__)

PAGE = """<!doctype html><meta charset=utf-8><title>RCA Dashboard</title>
<style>body{font-family:system-ui,sans-serif;margin:24px;background:#f6f7f9;color:#1d2330}
h1{font-size:20px}table{border-collapse:collapse;width:100%;background:#fff}
th,td{padding:8px 10px;border-bottom:1px solid #e3e6eb;text-align:left;font-size:14px}
th{background:#eef1f5}.root{color:#b42318;font-weight:600}.flap{color:#b54708;font-weight:600}</style>
<h1>Automated Root Cause Analysis - incidents</h1>
<table><thead><tr><th>Time</th><th>Type</th><th>Root cause</th><th>Symptoms</th><th>Raw alarms</th><th>Noise cut</th><th>Conf.</th><th>Explanation</th></tr></thead>
<tbody id=rows></tbody></table>
<script>
const esc=s=>String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function load(){const r=await fetch('/api/incidents');const d=await r.json();
document.getElementById('rows').innerHTML=d.map(i=>`<tr><td>${esc(new Date(i.detected_at*1000).toLocaleTimeString())}</td>
<td class=${i.type=='root_cause'?'root':'flap'}>${esc(i.type)}</td><td>${esc(i.root_cause.host)}/${esc(i.root_cause.service)}</td>
<td>${i.symptoms.length}</td><td>${i.raw_alarm_count}</td><td>${i.alarm_reduction_pct}%</td><td>${i.confidence}</td><td>${esc(i.explanation)}</td></tr>`).join('')}
load();setInterval(load,3000);
</script>"""


@app.route("/")
def index():
    return PAGE


@app.route("/api/incidents")
def api():
    return jsonify(incidents)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
