#!/opt/rca/venv/bin/python3
"""Nagios event handler -> Kafka topic 'raw-alarms'.

Usage (set in rca.cfg):
  nagios_event_handler.py host    HOST STATE STATETYPE ATTEMPT OUTPUT
  nagios_event_handler.py service HOST SERVICE STATE STATETYPE ATTEMPT OUTPUT
"""
import sys
import time
from rca_common import publish


def main(argv):
    if len(argv) < 2:
        return 1
    kind = argv[1]
    if kind == "host" and len(argv) >= 6:
        host, state, stype, attempt = argv[2:6]
        service, output = "HOST", (argv[6] if len(argv) > 6 else "")
    elif kind == "service" and len(argv) >= 7:
        host, service, state, stype, attempt = argv[2:7]
        output = argv[7] if len(argv) > 7 else ""
    else:
        return 1
    publish("raw-alarms", {
        "source": "nagios", "host": host, "service": service, "state": state,
        "state_type": stype, "attempt": attempt, "output": output, "ts": time.time(),
    })
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
