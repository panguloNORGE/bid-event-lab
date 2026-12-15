from lab.kafka_io import consumer, messages, publish
from lab.logs import get_logger

log = get_logger("validator")


def errors_in(bid):
    errors = []
    if bid.get("direction") not in ("up", "down"):
        errors.append("direction must be up or down")
    volume = bid.get("volume_mw")
    if not isinstance(volume, (int, float)) or volume <= 0:
        errors.append("volume_mw must be positive")
    if not isinstance(bid.get("price_eur_mwh"), (int, float)):
        errors.append("price_eur_mwh is missing")
    return errors


def main():
    seen = set()
    for _, bid in messages(consumer("validator", ["bids"])):
        bid_id = bid.get("bid_id")
        if bid_id in seen:
            log.warning("duplicate_ignored", bid_id=bid_id)
            continue
        seen.add(bid_id)
        errors = errors_in(bid)
        if errors:
            publish("bids.rejected", {**bid, "errors": errors}, key=bid_id)
            log.info("bid_rejected", bid_id=bid_id, errors=errors)
        else:
            publish("bids.validated", bid, key=bid_id)
            log.info("bid_validated", bid_id=bid_id, area=bid["area"])


if __name__ == "__main__":
    main()