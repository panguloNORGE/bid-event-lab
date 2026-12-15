import uuid


def make_bid(area, direction="up", volume_mw=50, price_eur_mwh=80.0, **extra):
    bid = {
        "schema_version": 1,
        "bid_id": str(uuid.uuid4()),
        "participant": "Kraftverk A",
        "area": area,
        "direction": direction,
        "volume_mw": volume_mw,
        "price_eur_mwh": price_eur_mwh,
        "period_start": "2026-12-15T10:00:00Z",
        "period_minutes": 15,
    }
    bid.update(extra)
    return bid