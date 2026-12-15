import uuid

from lab.events import make_bid
from lab.kafka_io import publish
from lab.testkit import wait_for_events, wait_for_log


def same_bid(bid):
    return lambda e: e.get("bid_id") == bid["bid_id"]


def test_valid_bid_is_validated(area):
    bid = make_bid(area)
    publish("bids", bid, key=bid["bid_id"])
    assert wait_for_events("bids.validated", same_bid(bid))


def test_invalid_bid_is_rejected_and_never_validated(area):
    bid = make_bid(area, volume_mw=-10)
    publish("bids", bid, key=bid["bid_id"])
    rejected = wait_for_events("bids.rejected", same_bid(bid))
    assert rejected and "volume_mw must be positive" in rejected[0]["errors"]
    assert not wait_for_events("bids.validated", same_bid(bid), timeout=5)


def test_duplicate_bid_is_processed_once(area):
    bid = make_bid(area)
    publish("bids", bid, key=bid["bid_id"])
    publish("bids", bid, key=bid["bid_id"])
    assert len(wait_for_events("bids.validated", same_bid(bid), count=2, timeout=10)) == 1
    assert wait_for_log("validator", "duplicate_ignored", bid_id=bid["bid_id"])


def test_cheapest_bids_are_activated_first(area):
    bids = [make_bid(area, price_eur_mwh=p) for p in (90, 40, 60)]
    for bid in bids:
        publish("bids", bid, key=bid["bid_id"])
    for bid in bids:  # bids and imbalance travel on different topics, so wait
        assert wait_for_log("activator", "bid_added_to_merit_order", bid_id=bid["bid_id"])

    imbalance = {"imbalance_id": str(uuid.uuid4()), "area": area,
                 "direction": "up", "volume_mw": 80}
    publish("imbalance", imbalance, key=imbalance["imbalance_id"])

    acts = wait_for_events("activations",
                           lambda e: e.get("imbalance_id") == imbalance["imbalance_id"],
                           count=3, timeout=10)
    assert [(a["price_eur_mwh"], a["volume_mw"]) for a in acts] == [(40, 50), (60, 30)]


def test_new_optional_field_does_not_break_consumers(area):
    # interoperability: a producer moves to schema v2 before the consumers do
    bid = make_bid(area, schema_version=2, reserve_type="mFRR")
    publish("bids", bid, key=bid["bid_id"])
    assert wait_for_events("bids.validated", same_bid(bid))


def test_every_consumer_sees_and_logs_the_same_bid(area):
    bid = make_bid(area)
    publish("bids", bid, key=bid["bid_id"])
    assert wait_for_log("validator", "bid_validated", bid_id=bid["bid_id"])
    assert wait_for_log("activator", "bid_added_to_merit_order", bid_id=bid["bid_id"])
    assert wait_for_log("audit", "event_seen", topic="bids", bid_id=bid["bid_id"])