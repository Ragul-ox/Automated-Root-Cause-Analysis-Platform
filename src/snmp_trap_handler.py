#!/opt/rca/venv/bin/python3
"""snmptrapd 'traphandle' script -> Kafka topic 'raw-alarms'.

snmptrapd pipes each trap to stdin:
  line 1: hostname        line 2: transport info (contains source IP)
  rest  : 'OID value' varbinds   (OIDs are printed as 'iso.3.6.1...' or '.1.3.6.1...')

Standard trap numbers (OID 1.3.6.1.6.3.1.1.5.N):
  1 coldStart, 2 warmStart  -> ignored (agent restart notices, not faults)
  3 linkDown                -> LINK CRITICAL
  4 linkUp                  -> LINK OK
  anything else             -> SNMP-TRAP WARNING
Net-SNMP agent notifications (OID 1.3.6.1.4.1.8072.4.0.N):
  1 start, 2 shutdown, 3 restart -> ignored (sent when snmpd is started, stopped or restarted)
"""
import json
import re
import sys
import time
from rca_common import publish

TOPOLOGY = "/etc/rca/topology.json"
IGNORED = {"1", "2"}   # coldStart, warmStart
NETSNMP_AGENT_NOTIFY = {"1", "2", "3"}   # nsNotifyStart, nsNotifyShutdown, nsNotifyRestart


def ip_to_host(ip):
    try:
        with open(TOPOLOGY) as f:
            for name, cfg in json.load(f)["hosts"].items():
                if cfg.get("ip") == ip:
                    return name
    except Exception:
        pass
    return ip


def classify(varbinds):
    """Return (service, state) or None if the trap should be ignored."""
    low = varbinds.lower()
    m = re.search(r"3\.6\.1\.6\.3\.1\.1\.5\.(\d+)", varbinds)
    num = m.group(1) if m else None
    agent = re.search(r"3\.6\.1\.4\.1\.8072\.4\.0\.(\d+)", varbinds)
    if agent and agent.group(1) in NETSNMP_AGENT_NOTIFY:
        return None
    if num in IGNORED or "coldstart" in low or "warmstart" in low:
        return None
    if num == "3" or "linkdown" in low:
        return "LINK", "CRITICAL"
    if num == "4" or "linkup" in low:
        return "LINK", "OK"
    return "SNMP-TRAP", "WARNING"


def main():
    lines = [l.rstrip("\n") for l in sys.stdin if l.strip()]
    if len(lines) < 2:
        return 1
    m = re.search(r"(\d+\.\d+\.\d+\.\d+)", lines[1])
    host = ip_to_host(m.group(1)) if m else lines[0]
    varbinds = " | ".join(lines[2:])

    result = classify(varbinds)
    if result is None:
        return 0
    service, state = result

    publish("raw-alarms", {
        "source": "snmp", "host": host, "service": service, "state": state,
        "state_type": "HARD", "output": varbinds[:300], "ts": time.time(),
    })
    return 0


if __name__ == "__main__":
    sys.exit(main())
