#!/opt/rca/venv/bin/python3
"""Summarise incidents.jsonl -> alarm reduction, time-to-RCA (for your report)."""
import json
import sys

path = sys.argv[1] if len(sys.argv) > 1 else "/var/log/rca/incidents.jsonl"
inc = [json.loads(l) for l in open(path) if l.strip()]
if not inc:
    sys.exit("no incidents found")
raw = sum(i["raw_alarm_count"] for i in inc)
roots = [i for i in inc if i["type"] == "root_cause"]
print(f"Incidents reported      : {len(inc)} ({len(roots)} root causes, {len(inc) - len(roots)} flapping)")
print(f"Raw alarms covered      : {raw}")
print(f"Alarm reduction         : {100 * (1 - len(inc) / raw):.1f}%")
print(f"Avg time to RCA         : {sum(i['time_to_rca_s'] for i in inc) / len(inc):.1f} s")
print(f"Avg confidence          : {sum(i['confidence'] for i in inc) / len(inc):.2f}")
