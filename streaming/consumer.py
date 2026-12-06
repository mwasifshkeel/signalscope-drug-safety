"""Keep a rolling 24 hour mean of PM2.5 from the Kafka topic and warn above a threshold."""
import argparse
import json
from collections import deque

from kafka import KafkaConsumer


class RollingMean:
    def __init__(self, size):
        self.values = deque(maxlen=size)

    def add(self, x):
        self.values.append(x)
        return sum(self.values) / len(self.values)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--topic", default="aq_lahore")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--threshold", type=float, default=150.0, help="ug/m3, 24 h mean")
    a = p.parse_args()

    window = RollingMean(24)
    consumer = KafkaConsumer(a.topic, bootstrap_servers=a.bootstrap, auto_offset_reset="earliest",
                             value_deserializer=lambda b: json.loads(b.decode()))
    for msg in consumer:
        v = msg.value
        mean = window.add(v["pm2_5"])
        flag = "  ALERT" if len(window.values) == 24 and mean > a.threshold else ""
        print(f"{v['time']}  pm2.5={v['pm2_5']:6.1f}  rolling24={mean:6.1f}{flag}", flush=True)


if __name__ == "__main__":
    main()
