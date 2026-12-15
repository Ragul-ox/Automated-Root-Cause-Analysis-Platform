#!/opt/rca/venv/bin/python3
"""RCA engine: raw alarms (Kafka) -> alarm suppression + root-cause incidents.

Algorithm
  1. Group alarms into a burst (session window): a burst ends when no new alarm arrives for
     --quiet seconds (default 12) or the burst is older than --window seconds (default 60). SOFT states are dropped.
  2. Flap detection: a check that toggles OK/non-OK >= 4 times in a burst is reported once as 'flapping'.
  3. Keep a persistent table of currently-failing (host, service) pairs.
  4. For each failing pair find its cause:
       service  -> same-host HOST failure -> same-host service dependency -> topmost failed ancestor host
       host     -> topmost failed ancestor host
     A pair that is its own cause is a ROOT CAUSE; everything else is a suppressed SYMPTOM.
  5. Emit one incident per NEW root cause (publish to Kafka 'root-causes', append to a JSONL log).

Run:  rca_engine.py                      (Kafka mode, service)
      simulate_alarms.py --stdout | rca_engine.py --stdin --topology ../config/topology.json   (offline test)
"""
import argparse
import json
import os
import sys
import time
import uuid
from collections import defaultdict

HOST_SVC = "HOST"
OK_STATES = {"OK", "UP"}


class Topology:
    def __init__(self, path):
        with open(path) as f:
            cfg = json.load(f)
        self.parent = {h: v.get("parent") for h, v in cfg["hosts"].items()}
        self.ip2host = {v["ip"]: h for h, v in cfg["hosts"].items() if v.get("ip")}
        self.service_deps = cfg.get("service_deps", {})

    def ancestors(self, host):
        out, p = [], self.parent.get(host)
        while p and p not in out:          # cycle guard
            out.append(p)
            p = self.parent.get(p)
        return out                          # nearest first, topmost last


class Correlator:
    def __init__(self, topo, window=60, quiet=12, flap_min=4):
        self.topo, self.window, self.quiet, self.flap_min = topo, window, quiet, flap_min
        self.buf = []          # alarms in the current burst
        self.state = {}        # (host, service) -> last failing alarm
        self.reported = set()  # roots already reported

    # ---------- input ----------
    def normalize(self, a):
        host = self.topo.ip2host.get(a.get("host"), a.get("host"))
        if not host or str(a.get("state_type", "HARD")).upper() == "SOFT":
            return None
        svc = a.get("service") or HOST_SVC
        return {
            "host": host,
            "service": HOST_SVC if svc.upper() == "HOST" else svc,
            "state": str(a.get("state", "")).upper(),
            "output": a.get("output", ""),
            "source": a.get("source", ""),
            "ts": float(a.get("ts") or time.time()),
        }

    def add(self, raw):
        a = self.normalize(raw)
        if a is None:
            return []
        out = []
        if self.buf and (a["ts"] - self.buf[-1]["ts"] > self.quiet
                         or a["ts"] - self.buf[0]["ts"] > self.window):
            out = self.flush(self.buf[-1]["ts"])
        self.buf.append(a)
        return out

    def flush_if_idle(self, now=None):
        now = now or time.time()
        if self.buf and now - self.buf[-1]["ts"] > self.quiet + 1:
            return self.flush(now)
        return []

    # ---------- correlation ----------
    def cause(self, key, failing, depth=0):
        host, svc = key
        if depth > 20:
            return key
        if svc != HOST_SVC:
            if (host, HOST_SVC) in failing:
                return self.cause((host, HOST_SVC), failing, depth + 1)
            for dep in self.topo.service_deps.get(svc, []):
                if (host, dep) in failing:
                    return self.cause((host, dep), failing, depth + 1)
        for anc in reversed(self.topo.ancestors(host)):      # topmost first
            if (anc, HOST_SVC) in failing:
                return (anc, HOST_SVC)
        return key

    def flush(self, now=None):
        if not self.buf:
            return []
        buf, self.buf = self.buf, []
        now = now or buf[-1]["ts"]
        per_key = defaultdict(list)
        for a in sorted(buf, key=lambda x: x["ts"]):
            per_key[(a["host"], a["service"])].append(a)

        incidents = []
        for key, alist in per_key.items():
            flips = sum(1 for x, y in zip(alist, alist[1:])
                        if (x["state"] in OK_STATES) != (y["state"] in OK_STATES))
            if flips >= self.flap_min:
                self.state.pop(key, None)
                self.reported.discard(key)
                span = round(alist[-1]["ts"] - alist[0]["ts"])
                incidents.append(self._incident("flapping", key, alist[-1], [], len(alist), buf, now,
                                                f"{key[0]}/{key[1]} changed state {flips} times in "
                                                f"{span}s - flapping; individual alarms suppressed", 0.8))
            elif alist[-1]["state"] in OK_STATES:
                self.state.pop(key, None)
                self.reported.discard(key)
            else:
                self.state[key] = alist[-1]

        failing = set(self.state)
        causes = {k: self.cause(k, failing) for k in failing}
        roots = {k for k, c in causes.items() if c == k}
        self.reported &= roots

        for root in sorted(roots - self.reported):
            symptoms = sorted(k for k, c in causes.items() if c == root and k != root)
            self.reported.add(root)
            raw_n = sum(len(per_key[k]) for k in [root, *symptoms] if k in per_key) or 1
            hosts = sorted({h for h, _ in symptoms} - {root[0]})
            what = "is DOWN" if root[1] == HOST_SVC else f"service {root[1]} is {self.state[root]['state']}"
            expl = f"{root[0]} {what}."
            if symptoms:
                expl += f" Suppressed {len(symptoms)} dependent alarm(s)" + \
                        (f" on {', '.join(hosts)}" if hosts else "") + \
                        " (downstream in topology / service dependency)."
            conf = min(0.99, 0.5 + min(0.35, 0.05 * len(symptoms)) + (0.1 if root[1] == HOST_SVC else 0))
            incidents.append(self._incident("root_cause", root, self.state[root], symptoms,
                                            raw_n, buf, now, expl, round(conf, 2)))
        return incidents

    def _incident(self, typ, key, alarm, symptoms, raw_n, buf, now, expl, conf):
        w0, w1 = min(a["ts"] for a in buf), max(a["ts"] for a in buf)
        return {
            "incident_id": uuid.uuid4().hex[:8],
            "type": typ,
            "root_cause": {"host": key[0], "service": key[1], "state": alarm["state"], "output": alarm["output"]},
            "symptoms": [{"host": h, "service": s} for h, s in symptoms],
            "raw_alarm_count": raw_n,
            "suppressed_count": max(raw_n - 1, 0),
            "alarm_reduction_pct": round(100 * (1 - 1 / raw_n), 1) if raw_n else 0,
            "confidence": conf,
            "explanation": expl,
            "window_start": w0, "window_end": w1,
            "detected_at": now, "time_to_rca_s": round(max(now - w0, 0), 1),
        }


class Sink:
    def __init__(self, logfile=None, producer=None, topic="root-causes"):
        self.logfile, self.producer, self.topic = logfile, producer, topic

    def emit(self, incidents):
        for inc in incidents:
            rc = inc["root_cause"]
            tag = "ROOT CAUSE" if inc["type"] == "root_cause" else "FLAPPING  "
            print(f"[{tag}] {rc['host']}/{rc['service']:<9} conf={inc['confidence']:<4} "
                  f"raw={inc['raw_alarm_count']:<3} -> 1  ({inc['alarm_reduction_pct']}% less noise)\n"
                  f"             {inc['explanation']}", flush=True)
            if self.logfile:
                with open(self.logfile, "a") as f:
                    f.write(json.dumps(inc) + "\n")
            if self.producer:
                self.producer.send(self.topic, inc)
        if self.producer and incidents:
            self.producer.flush()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topology", default=os.getenv("RCA_TOPOLOGY", "/etc/rca/topology.json"))
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--raw-topic", default="raw-alarms")
    ap.add_argument("--out-topic", default="root-causes")
    ap.add_argument("--window", type=int, default=60, help="max burst length in seconds")
    ap.add_argument("--quiet", type=int, default=12, help="seconds without new alarms that end a burst")
    ap.add_argument("--log", default=os.getenv("RCA_LOG", "/var/log/rca/incidents.jsonl"))
    ap.add_argument("--stdin", action="store_true", help="read JSON alarms from stdin (offline test)")
    args = ap.parse_args()

    corr = Correlator(Topology(args.topology), window=args.window, quiet=args.quiet)

    if args.stdin:
        sink = Sink(logfile=os.getenv("RCA_LOG") or None)
        for line in sys.stdin:
            if line.strip():
                sink.emit(corr.add(json.loads(line)))
        sink.emit(corr.flush())
        return

    from kafka import KafkaConsumer, KafkaProducer
    consumer = KafkaConsumer(args.raw_topic, bootstrap_servers=args.bootstrap,
                             group_id="rca-engine", auto_offset_reset="latest")
    producer = KafkaProducer(bootstrap_servers=args.bootstrap,
                             value_serializer=lambda v: json.dumps(v).encode())
    sink = Sink(args.log, producer, args.out_topic)
    print(f"RCA engine running: quiet={args.quiet}s max-window={args.window}s topic={args.raw_topic}", flush=True)
    while True:
        for _, msgs in consumer.poll(timeout_ms=500).items():
            for m in msgs:
                try:
                    alarm = json.loads(m.value)
                except ValueError:
                    continue
                sink.emit(corr.add(alarm))
        sink.emit(corr.flush_if_idle())


if __name__ == "__main__":
    main()
