"""
Kafka producer: streams card transactions in real time.

Each message = one transaction (JSON) with the 17 raw Phase 1 columns
plus 'scenario' and 'produced_at' (used by the dashboard for latency).
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from generator import TransactionGenerator

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "10"))
SIM_SECONDS_PER_EVENT = float(os.getenv("SIM_SECONDS_PER_EVENT", "15"))  # 10 ev/s x 15 s = 150x speed
CAMPAIGN_EVERY_SEC = float(os.getenv("CAMPAIGN_EVERY_SEC", "180"))       # a fraud attack every 3 min
CAMPAIGN_LENGTH_SEC = float(os.getenv("CAMPAIGN_LENGTH_SEC", "20"))
SEED = int(os.getenv("SEED", "7"))


def wait_for_kafka(admin, retries=60):
    for i in range(retries):
        try:
            admin.list_topics(timeout=5)
            return
        except Exception as e:  # broker still starting
            print(f"waiting for Kafka ({i + 1}/{retries}): {e}", flush=True)
            time.sleep(2)
    raise RuntimeError("Kafka not reachable")


def ensure_topic(admin):
    if TOPIC not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])[TOPIC].result()
        print(f"created topic '{TOPIC}' (3 partitions)", flush=True)


def delivery_report(err, msg):
    if err is not None:
        print(f"delivery failed: {err}", flush=True)


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    wait_for_kafka(admin)
    ensure_topic(admin)

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50, "acks": "1"})
    # IDs start from the current time in ms -> unique across restarts (MongoDB _id = transaction_id)
    gen = TransactionGenerator(seed=SEED, start_id=int(time.time() * 1000))

    sim_time = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    started = time.time()
    interval = 1.0 / EVENTS_PER_SEC
    sent = 0
    print(f"producing to '{TOPIC}' at {EVENTS_PER_SEC}/s "
          f"(simulated clock x{EVENTS_PER_SEC * SIM_SECONDS_PER_EVENT:.0f})", flush=True)

    while True:
        elapsed = time.time() - started
        campaign = CAMPAIGN_EVERY_SEC > 0 and (elapsed % CAMPAIGN_EVERY_SEC) > (CAMPAIGN_EVERY_SEC - CAMPAIGN_LENGTH_SEC)
        txn = gen.next(sim_time, campaign=campaign)
        txn["produced_at"] = datetime.now(timezone.utc).isoformat()

        producer.produce(TOPIC, key=str(txn["customer_id"]), value=json.dumps(txn).encode("utf-8"),
                         callback=delivery_report)
        producer.poll(0)
        sent += 1
        sim_time += timedelta(seconds=SIM_SECONDS_PER_EVENT)

        if sent % 100 == 0:
            print(f"sent {sent:>7} | sim time {sim_time:%H:%M} | "
                  f"{'FRAUD CAMPAIGN' if campaign else 'normal'}", flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    main()
