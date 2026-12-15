import json
import time
import uuid

from lab.kafka_io import consumer


def wait_for_events(topic, match, count=1, timeout=20):
    c = consumer(f"test-{uuid.uuid4()}", [topic])
    found, end = [], time.time() + timeout
    try:
        while time.time() < end and len(found) < count:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            event = json.loads(msg.value())
            if match(event):
                found.append(event)
    finally:
        c.close()
    return found


def wait_for_log(service, event, timeout=20, **fields):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with open(f"logs/{service}.log") as f:
                records = [json.loads(line) for line in f if line.strip()]
        except FileNotFoundError:
            records = []
        for rec in records:
            if rec.get("event") == event and all(rec.get(k) == v for k, v in fields.items()):
                return rec
        time.sleep(0.5)
    return None