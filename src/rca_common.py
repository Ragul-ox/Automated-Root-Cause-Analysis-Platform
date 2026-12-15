"""Shared helper: publish a JSON message to Kafka; never block or crash the caller."""
import json
import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
SPOOL = "/var/tmp/rca-unsent.jsonl"   # fallback if Kafka is unreachable


def publish(topic, payload):
    try:
        from kafka import KafkaProducer
        p = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode(),
            max_block_ms=3000, request_timeout_ms=3000, retries=1,
        )
        p.send(topic, payload)
        p.flush(3)
        p.close()
    except Exception as exc:  # keep Nagios/snmptrapd healthy no matter what
        with open(SPOOL, "a") as f:
            f.write(json.dumps({"topic": topic, "payload": payload, "error": str(exc)}) + "\n")
