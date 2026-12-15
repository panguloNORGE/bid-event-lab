from collections import defaultdict

from lab.kafka_io import consumer, messages, publish
from lab.logs import get_logger

log = get_logger("activator")


def main():
    book = defaultdict(list)
    for topic, event in messages(consumer("activator", ["bids.validated", "imbalance"])):
        if topic == "bids.validated":
            book[(event["area"], event["direction"])].append(event)
            log.info("bid_added_to_merit_order", bid_id=event["bid_id"], area=event["area"])
            continue

        need = event["volume_mw"]
        key = (event["area"], event["direction"])
        for bid in sorted(book[key], key=lambda b: b["price_eur_mwh"]):
            if need <= 0:
                break
            volume = min(bid["volume_mw"], need)
            need -= volume
            bid["volume_mw"] -= volume
            publish("activations", {
                "imbalance_id": event["imbalance_id"],
                "bid_id": bid["bid_id"],
                "area": event["area"],
                "direction": event["direction"],
                "volume_mw": volume,
                "price_eur_mwh": bid["price_eur_mwh"],
            }, key=bid["bid_id"])
            log.info("bid_activated", bid_id=bid["bid_id"], volume_mw=volume,
                     imbalance_id=event["imbalance_id"])
        book[key] = [b for b in book[key] if b["volume_mw"] > 0]


if __name__ == "__main__":
    main()