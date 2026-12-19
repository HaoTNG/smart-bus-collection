#!/usr/bin/env python3
"""
Replay the bus GPS CSV into a Kafka topic.

Load CSV -> drop exact duplicates -> sort by gps_datetime ->
send each row as a JSON message (key = bus_code), paced by --speedup.
"""
import argparse
import json
import logging
import os
import sys
import tempfile
import time
from urllib.parse import urlparse

import pandas as pd
from confluent_kafka import KafkaException, Producer

from cloud.kafka_auth import confluent_kafka_auth_options

TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logging(log_file):
    os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    log = logging.getLogger("producer")
    log.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file)):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    return log


def load_data(path, limit, log):
    log.info("Reading %s", path)
    df = pd.read_csv(path)
    log.info("Loaded %d rows", len(df))

    before = len(df)
    df = df.drop_duplicates()
    log.info("Dropped %d exact duplicate rows, %d remain", before - len(df), len(df))

    df["gps_datetime"] = pd.to_datetime(df["gps_datetime"])
    df = df.sort_values("gps_datetime", kind="stable").reset_index(drop=True)
    log.info("Sorted by gps_datetime: %s -> %s",
             df["gps_datetime"].iloc[0], df["gps_datetime"].iloc[-1])

    if limit:
        df = df.head(limit)
        log.info("Limited to the first %d rows (--limit)", len(df))
    return df


def localize_input(path, temp_dir):
    if not path.startswith("gs://"):
        return path

    parsed = urlparse(path)
    if not parsed.netloc or not parsed.path.lstrip("/"):
        raise ValueError("GCS input must use gs://BUCKET/OBJECT")

    from google.cloud import storage

    local_path = os.path.join(temp_dir, "bus_gps_dataset.csv")
    storage.Client().bucket(parsed.netloc).blob(parsed.path.lstrip("/")).download_to_filename(
        local_path
    )
    return local_path


def to_records(df):
    """Convert rows to JSON-friendly dicts (timestamp as text, NaN as null)."""
    out = df.assign(gps_datetime=df["gps_datetime"].dt.strftime(TIME_FORMAT)).astype(object)
    out = out.where(out.notna(), None)
    return out.to_dict("records")


def main():
    p = argparse.ArgumentParser(description="Replay bus GPS data into Kafka")
    p.add_argument("--file", default=os.environ.get(
        "DATASET_PATH", "data/bus_gps_dataset.csv"), help="local path or gs://bucket/object")
    p.add_argument("--topic", default="bus-gps")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--auth", choices=("none", "oauth"),
                   default=os.environ.get("KAFKA_AUTH", "none"))
    p.add_argument("--speedup", type=float, default=60.0,
                   help="replay speed vs real time (60 = 60x faster, 0 = as fast as possible)")
    p.add_argument("--limit", type=int, default=0, help="only send the first N rows (0 = all)")
    p.add_argument("--report-every", type=float, default=5.0, help="seconds between progress logs")
    p.add_argument("--log-file", default="logs/producer.log")
    args = p.parse_args()

    log = setup_logging(args.log_file)
    log.info("Settings: %s", vars(args))

    with tempfile.TemporaryDirectory(prefix="smartbus-producer-") as temp_dir:
        local_file = localize_input(args.file, temp_dir)
        df = load_data(local_file, args.limit, log)
    offsets = (df["gps_datetime"] - df["gps_datetime"].iloc[0]).dt.total_seconds().to_numpy()
    records = to_records(df)

    try:
        producer = Producer({
            "bootstrap.servers": args.bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 20,
            **confluent_kafka_auth_options(args.auth),
        })
    except KafkaException as exc:
        log.error("Cannot create Kafka producer for %s. Is the container running?: %s",
                  args.bootstrap, exc)
        sys.exit(1)
    log.info("Connected to Kafka at %s, sending to topic '%s'", args.bootstrap, args.topic)

    stats = {"sent": 0, "acked": 0, "failed": 0}

    def on_delivery(exc, message):
        if exc is None:
            stats["acked"] += 1
            return
        stats["failed"] += 1
        log.error("Delivery failed for %s[%d]: %s",
                  message.topic(), message.partition(), exc)

    start = time.monotonic()
    last_report = start
    try:
        for i, (rec, offset) in enumerate(zip(records, offsets)):
            if args.speedup > 0:
                wait = start + offset / args.speedup - time.monotonic()
                if wait > 0.01:
                    time.sleep(wait)

            producer.produce(
                args.topic,
                key=rec["bus_code"].encode("utf-8"),
                value=json.dumps(rec).encode("utf-8"),
                on_delivery=on_delivery,
            )
            producer.poll(0)
            stats["sent"] += 1
            if i < 3:
                log.info("Sample message %d: %s", i + 1, rec)

            now = time.monotonic()
            if now - last_report >= args.report_every:
                log.info("Progress: sent=%d acked=%d failed=%d | data time=%s | %.0f msg/s",
                         stats["sent"], stats["acked"], stats["failed"],
                         rec["gps_datetime"], stats["sent"] / (now - start))
                last_report = now
    except KeyboardInterrupt:
        log.warning("Interrupted by user, flushing pending messages")
    finally:
        remaining = producer.flush(timeout=30)
        if remaining:
            log.error("%d message(s) remained undelivered after flush", remaining)
        elapsed = time.monotonic() - start
        log.info("DONE: sent=%d acked=%d failed=%d in %.1fs (%.0f msg/s)",
                 stats["sent"], stats["acked"], stats["failed"], elapsed,
                 stats["sent"] / elapsed if elapsed else 0)


if __name__ == "__main__":
    main()
