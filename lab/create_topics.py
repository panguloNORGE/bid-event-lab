import time

from confluent_kafka.admin import AdminClient, NewTopic

from lab.config import BOOTSTRAP, TOPICS

admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
for _ in range(30):
    try:
        existing = admin.list_topics(timeout=5).topics
        break
    except Exception:
        time.sleep(2)
else:
    raise SystemExit("Kafka is not reachable")

new = [NewTopic(t, num_partitions=1, replication_factor=1) for t in TOPICS if t not in existing]
if new:
    for topic, future in admin.create_topics(new).items():
        future.result()
        print("created", topic)