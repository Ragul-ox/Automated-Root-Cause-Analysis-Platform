#!/opt/rca/venv/bin/python3
"""Alarm-storm simulator for testing / demo.

  simulate_alarms.py --scenario parent_down            # send to Kafka in real time
  simulate_alarms.py --scenario all --stdout | rca_engine.py --stdin --topology ../config/topology.json
"""
import argparse
import json
import sys
import time

H, U = "HOST", "UNREACHABLE"


def a(t, host, svc, state, stype="HARD", out=""):
    return (t, {"source": "nagios", "host": host, "service": svc, "state": state,
                "state_type": stype, "output": out})


def recover(t, pairs):
    return [a(t + i * 0.5, h, s, "UP" if s == H else "OK") for i, (h, s) in enumerate(pairs)]


def leaf():
    ev = [a(0, "web-server", "PING", "CRITICAL", "SOFT"),
          a(5, "web-server", "PING", "CRITICAL", out="PING CRITICAL - 100% packet loss"),
          a(15, "web-server", "PING", "CRITICAL"), a(25, "web-server", "PING", "CRITICAL")]
    return ev + recover(40, [("web-server", "PING")])


def parent_down():
    ev = [a(0, "core-switch", H, "DOWN", out="CRITICAL - Host Unreachable")]
    affected = [("dist-switch1", H), ("dist-switch2", H), ("web-server", H), ("app-server", H), ("db-server", H),
                ("web-server", "PING"), ("web-server", "HTTP"), ("web-server", "SSH"), ("web-server", "MySQL"),
                ("app-server", "PING"), ("app-server", "HTTP"), ("db-server", "PING"), ("db-server", "SSH")]
    for rep in range(3):                       # repeated notifications = alarm storm
        for i, (h, s) in enumerate(affected):
            ev.append(a(1 + rep * 9 + i * 0.3, h, s, U if s == H else "CRITICAL"))
    ev.append(a(2, "app-server", "SSH", "CRITICAL", "SOFT"))
    ev.append(a(3, "dist-switch1", "LINK", "CRITICAL"))
    return ev + recover(45, [("core-switch", H)] + affected + [("dist-switch1", "LINK")])


def flapping():
    ev = [a(i * 3, "app-server", "PING", "CRITICAL" if i % 2 == 0 else "OK") for i in range(7)]
    return ev


def multi():
    ev = [a(0, "dist-switch2", H, "DOWN"), a(2, "db-server", H, U), a(2.5, "db-server", "PING", "CRITICAL"),
          a(3, "web-server", "MySQL", "CRITICAL", out="Connection refused"),
          a(4, "web-server", "HTTP", "CRITICAL"), a(14, "web-server", "HTTP", "CRITICAL")]
    return ev + recover(45, [("dist-switch2", H), ("db-server", H), ("db-server", "PING"),
                             ("web-server", "MySQL"), ("web-server", "HTTP")])


SCENARIOS = {"leaf": leaf, "parent_down": parent_down, "flapping": flapping, "multi": multi}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="parent_down", choices=[*SCENARIOS, "all"])
    ap.add_argument("--stdout", action="store_true", help="print JSON lines with synthetic timestamps")
    ap.add_argument("--bootstrap", default="localhost:9092")
    args = ap.parse_args()
    names = list(SCENARIOS) if args.scenario == "all" else [args.scenario]

    producer = None
    if not args.stdout:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=args.bootstrap,
                                 value_serializer=lambda v: json.dumps(v).encode())
    base = 1_700_000_000.0 if args.stdout else time.time()
    for name in names:
        events = sorted(SCENARIOS[name](), key=lambda e: e[0])
        print(f"# scenario: {name} ({len(events)} alarms)", file=sys.stderr)
        start = time.time()
        for off, alarm in events:
            if args.stdout:
                alarm["ts"] = base + off
                print(json.dumps(alarm))
            else:
                time.sleep(max(0, off - (time.time() - start)))
                alarm["ts"] = time.time()
                producer.send("raw-alarms", alarm)
        if producer:
            producer.flush()
        base += max(o for o, _ in events) + 40   # gap > correlation window
        if not args.stdout and name != names[-1]:
            time.sleep(40)


if __name__ == "__main__":
    main()
