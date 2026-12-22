"""Run the METAR processor until SIGINT or SIGTERM."""

import logging
import os
import time
from pathlib import Path

from dotenv import load_dotenv
from quixstreams.models.topics.exceptions import TopicNotFoundError

from src.processor.stream import build_application


def main():
    load_dotenv()
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    if not broker:
        raise SystemExit("Set KAFKA_BOOTSTRAP_SERVERS")

    # A newly created changelog can be missing from the next metadata response.
    for attempt in range(3):
        try:
            app = build_application(
                broker,
                Path(os.getenv("PROCESSOR_STATE_DIR", "data/local/processor")),
                group=os.getenv("PROCESSOR_GROUP", "metar-processor-v1"),
                topic_prefix=os.getenv("PROCESSOR_TOPIC_PREFIX", ""),
            )
            break
        except TopicNotFoundError as exc:
            if attempt == 2:
                raise
            logging.warning("Waiting for Kafka topic metadata: %s", exc)
            time.sleep(1)
    app.run(collect=False)


if __name__ == "__main__":
    main()
