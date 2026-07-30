import os
from pathlib import Path


def get_env(name: str, default: str) -> str:
    return os.getenv(name, default)


def get_float_env(name: str, default: float) -> float:
    value = os.getenv(name)

    if value is None or value.strip() == "":
        return default

    return float(value)


def get_bool_env(name: str, default: bool) -> bool:
    value = os.getenv(name)

    if value is None:
        return default

    return value.strip().lower() in {"1", "true", "yes", "y"}


KAFKA_BOOTSTRAP = get_env("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = get_env("KAFKA_TOPIC", "amazon-reviews-raw")

PUBLISH_RATE = get_float_env("PUBLISH_RATE", 10.0)
DATA_PATH = Path(get_env("DATA_PATH", "/data/amazon"))
REPLAY_LOOP = get_bool_env("REPLAY_LOOP", True)

LOG_LEVEL = get_env("LOG_LEVEL", "INFO")

CONSUMER_MAX_MESSAGES = int(get_env("CONSUMER_MAX_MESSAGES", "10"))
