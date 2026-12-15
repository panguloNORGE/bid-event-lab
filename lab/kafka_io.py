import json

from confluent_kafka import Consumer, Producer

from lab.config import BOOTSTRAP

_producer = None


def publish(topic, event, key=None):
    global _producer
    if _producer is None:
        _producer = Producer({"bootstrap.servers": BOOTSTRAP})
    _producer.produce(topic, key=key, value=json.dumps(event).encode())
    _producer.flush()


def consumer(group_id, topics):
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
    })
    c.subscribe(topics)
    return c


def messages(c):
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        yield msg.topic(), json.loads(msg.value())