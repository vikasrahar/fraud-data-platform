"""Replays the data into Kafka as if payments were arriving now.

A topic that already holds all its messages is skipped, so running again is safe.
"""
import json
import time

import pandas as pd

from jobs.common import RAW, STORAGE, TOPICS, DATA, config, spark_session, step
from src.simulate import make_transfers

IEEE_COLUMNS = ["TransactionID", "isFraud", "TransactionDT", "TransactionAmt", "ProductCD", "card1",
                "card4", "card6", "P_emaildomain", "C1", "C13", "C14", "D1", "D15"]


def read_sanctioned_names():
    """The OFAC file has no header row. Column 2 is the name."""
    table = pd.read_csv(RAW / "sdn.csv", header=None, usecols=[1, 2], names=["name", "type"],
                        encoding="latin-1")
    table = table[table["type"].astype(str).str.strip() == "individual"]
    return table["name"].dropna().tolist()


def ulb_messages():
    table = pd.read_csv(RAW / "creditcard.csv")
    table.insert(0, "txn_id", [f"U{i:07d}" for i in range(len(table))])
    return table


def ieee_messages(limit):
    folder = RAW / "ieee"
    if not (folder / "train_transaction.csv").exists():
        return None
    table = pd.read_csv(folder / "train_transaction.csv", usecols=IEEE_COLUMNS,
                        nrows=limit or None)
    identity = pd.read_csv(folder / "train_identity.csv", usecols=["TransactionID", "DeviceType"])
    table = table.merge(identity, on="TransactionID", how="left")
    table.insert(0, "txn_id", "I" + table["TransactionID"].astype(str))
    return table


def transfer_messages(settings):
    t = settings["transfers"]
    rows = make_transfers(settings["data"]["transfer_start_date"], t["days"], t["customers"],
                          t["per_day"], read_sanctioned_names(), t["planted_sanctioned_payees"])
    return pd.DataFrame(rows)


def as_lines(table):
    """One JSON text per row. Empty values become null."""
    return table.to_json(orient="records", lines=True).splitlines()


def send_to_kafka(topic, lines, per_second):
    from confluent_kafka import Consumer, Producer, TopicPartition

    consumer = Consumer({"bootstrap.servers": "kafka:19092", "group.id": "producer-check"})
    partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
    already = sum(consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
                  for p in partitions)
    consumer.close()
    if already >= len(lines):
        print(f"{topic}: already holds {already:,} messages, nothing sent")
        return 0

    producer = Producer({"bootstrap.servers": "kafka:19092", "linger.ms": 50,
                         "compression.type": "lz4", "enable.idempotence": True})
    failures = []

    def check(error, message):
        if error:
            failures.append(str(error))

    started = time.time()
    for number, line in enumerate(lines):
        key = json.loads(line)["txn_id"]
        while True:
            try:
                producer.produce(topic, key=key, value=line, on_delivery=check)
                break
            except BufferError:               # the send queue is full, so wait a moment
                producer.poll(0.5)
        producer.poll(0)
        if per_second and number % per_second == 0:
            time.sleep(max(0, number / per_second - (time.time() - started)))
    producer.flush()
    if failures:
        raise RuntimeError(f"{len(failures)} messages failed, first error: {failures[0]}")
    return len(lines)


def main():
    settings = config()
    spark = spark_session("produce")
    with step(spark, "produce") as counts:
        sources = {"ulb": ulb_messages(),
                   "ieee": ieee_messages(settings["data"]["ieee_max_rows"]),
                   "transfers": transfer_messages(settings)}
        for name, table in sources.items():
            if table is None:
                continue
            lines = as_lines(table)
            counts["rows_in"] += len(lines)
            if STORAGE == "local":              # tests: files stand in for Kafka
                folder = DATA / "topics" / TOPICS[name]
                folder.mkdir(parents=True, exist_ok=True)
                (folder / "messages.jsonl").write_text("\n".join(lines) + "\n")
                counts["rows_out"] += len(lines)
            else:
                counts["rows_out"] += send_to_kafka(TOPICS[name], lines,
                                                    settings["kafka"]["messages_per_second"])


if __name__ == "__main__":
    main()
