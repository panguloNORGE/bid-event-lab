import os

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092")
TOPICS = ["bids", "bids.validated", "bids.rejected", "imbalance", "activations"]