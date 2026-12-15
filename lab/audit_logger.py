from lab.config import TOPICS
from lab.kafka_io import consumer, messages
from lab.logs import get_logger

log = get_logger("audit")


def main():
    for topic, event in messages(consumer("audit", TOPICS)):
        log.info("event_seen", topic=topic, bid_id=event.get("bid_id"),
                 imbalance_id=event.get("imbalance_id"))


if __name__ == "__main__":
    main()