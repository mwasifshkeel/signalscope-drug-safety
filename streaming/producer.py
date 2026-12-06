"""Replay November 2025 Lahore air quality rows to Kafka, one hour of data per tick."""
import argparse
import json
import time

import pandas as pd
from kafka import KafkaProducer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", default="data/raw/aq_lahore_2025.csv")
    p.add_argument("--topic", default="aq_lahore")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--interval", type=float, default=1.0, help="seconds between messages")
    a = p.parse_args()

    df = pd.read_csv(a.file, parse_dates=["time"])
    df = df[(df.time >= "2025-11-01") & (df.time < "2025-12-01")]
    producer = KafkaProducer(bootstrap_servers=a.bootstrap,
                             value_serializer=lambda v: json.dumps(v).encode())
    for row in df.itertuples():
        producer.send(a.topic, {"city": row.city, "time": row.time.isoformat(), "pm2_5": row.pm2_5})
        print("sent", row.time, row.pm2_5, flush=True)
        time.sleep(a.interval)
    producer.flush()


if __name__ == "__main__":
    main()
