import csv
import json
import logging
import time
from pathlib import Path
from typing import Iterable

from confluent_kafka import KafkaException, Producer

from app.amazon_mapper import map_amazon_row_to_message
from app.logging_config import setup_logging
from app.settings import (
    DATA_PATH,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    PUBLISH_RATE,
    REPLAY_LOOP,
)


logger = logging.getLogger(__name__)


def create_kafka_producer() -> Producer:
    for attempt in range(1, 11):
        try:
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
            # Force a broker round-trip so connection failures surface here,
            # not on the first publish_message() call.
            producer.list_topics(timeout=5)
            logger.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP)
            return producer

        except KafkaException as exc:
            logger.warning("Kafka not available yet (%s). Attempt %s/10", exc, attempt)
            time.sleep(3)

    raise RuntimeError("Could not connect to Kafka")


def publish_message(producer: Producer, message: dict) -> None:
    key = message["review_id"]
    producer.produce(
        KAFKA_TOPIC,
        key=str(key).encode("utf-8"),
        value=json.dumps(message).encode("utf-8"),
    )
    producer.poll(0)


def sleep_for_publish_rate() -> None:
    if PUBLISH_RATE <= 0:
        return

    time.sleep(1.0 / PUBLISH_RATE)


def publish_rows(
    producer: Producer,
    rows: Iterable[dict],
    source_name: str,
    published_count_start: int = 0,
) -> int:
    published_count = published_count_start
    skipped_count = 0

    for row in rows:
        try:
            message = map_amazon_row_to_message(row)
            publish_message(producer, message)

            published_count += 1

            if published_count % 1000 == 0:
                producer.flush()
                logger.info("Published %s reviews", published_count)

            sleep_for_publish_rate()

        except ValueError as exc:
            skipped_count += 1
            logger.warning("Skipping malformed row from %s: %s", source_name, exc)

    producer.flush()

    logger.info(
        "Finished source=%s published_total=%s skipped_in_source=%s",
        source_name,
        published_count,
        skipped_count,
    )

    return published_count


def read_csv_file(file_path: Path) -> Iterable[dict]:
    with file_path.open("r", encoding="utf-8", errors="replace", newline="") as file:
        reader = csv.DictReader(file)
        yield from reader


def list_replay_files() -> list[Path]:
    return sorted(DATA_PATH.glob("*.csv")) + sorted(DATA_PATH.glob("*.CSV"))


def run_replay_mode(producer: Producer) -> None:
    files = list_replay_files()

    if not files:
        raise RuntimeError(
            f"No Amazon review CSV files found in {DATA_PATH}. Run the downloader first."
        )

    logger.info("Starting replay mode")
    logger.info("Found %s files", len(files))
    logger.info("Publish rate: %s reviews/sec", PUBLISH_RATE)

    published_count = 0

    while True:
        for file_path in files:
            logger.info("Reading replay file: %s", file_path.name)
            rows = read_csv_file(file_path)
            published_count = publish_rows(
                producer=producer,
                rows=rows,
                source_name=file_path.name,
                published_count_start=published_count,
            )

        if not REPLAY_LOOP:
            logger.info("Replay complete. REPLAY_LOOP=false, exiting.")
            break

        logger.info("Replay reached end of files. Looping again.")


def main() -> None:
    setup_logging()

    producer = create_kafka_producer()
    run_replay_mode(producer)


if __name__ == "__main__":
    main()
