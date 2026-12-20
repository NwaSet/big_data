"""Score iRail events as they arrive and acknowledge them after the Neo4j write."""

import json
import os
import signal
from threading import Event

import joblib
from confluent_kafka import Consumer, KafkaException

from delay_model import MODEL_DIR, next_arrival, score_arrivals
from prediction_graph import prediction_driver, save_predictions


def decode_arrival(record):
    try:
        message = json.loads(record.value())
        arrival = next_arrival(message)
        if arrival is None:
            return None
        for field in ("train", "from_station_id", "station_id", "from_station", "station"):
            if not isinstance(arrival[field], str) or not arrival[field].strip():
                raise ValueError(f"Invalid {field}")
        return arrival
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as error:
        print(f"Skipping invalid iRail event at {record.partition()}:{record.offset()}: {error}")
        return None


def consume(consumer, driver, stopping):
    current = MODEL_DIR / "current"
    version = None
    consumer.subscribe(["irail"])
    print("Listening for iRail observations.")
    while not stopping.is_set():
        record = consumer.poll(1.0)
        if record is None:
            continue
        if record.error():
            raise KafkaException(record.error())

        arrival = decode_arrival(record)
        if arrival is not None:
            published = current.resolve(strict=True)
            if published != version:
                model = joblib.load(published / "model.joblib")
                version = published
                print(f"Loaded model {version.name}")
            rows = score_arrivals(model, [arrival]).to_dict("records")
            save_predictions(rows, version.name, driver)
            print(f"{arrival['train']} {arrival['from_station']} -> {arrival['station']}: "
                  f"{rows[0]['delay_band']} (offset {record.offset()})")

        # A failed write exits before the commit. Docker restarts the consumer and
        # Neo4j MERGE makes replay safe if the previous transaction already committed.
        consumer.commit(message=record, asynchronous=False)


def main():
    stopping = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    while not (MODEL_DIR / "current/model.joblib").is_file():
        print("Waiting for the first arrival_delay model.")
        if stopping.wait(30):
            return

    with prediction_driver() as driver:
        consumer = Consumer({
            "bootstrap.servers": os.environ["KAFKA"],
            "group.id": "irail-arrival-predictions",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })
        try:
            consume(consumer, driver, stopping)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
