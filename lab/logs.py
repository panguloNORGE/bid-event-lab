import os

import structlog


def get_logger(service):
    os.makedirs("logs", exist_ok=True)
    log_file = open(f"logs/{service}.log", "a", buffering=1)
    return structlog.wrap_logger(
        structlog.WriteLogger(file=log_file),
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
    ).bind(service=service)