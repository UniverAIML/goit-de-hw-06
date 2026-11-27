"""Крок 1. Імітація одного датчика.

Один запуск = один датчик з постійним випадковим ID. Щоб імітувати кілька
датчиків, запустіть скрипт кілька разів одночасно (в окремих терміналах).

Значення змінюються випадковим блуканням (кожне наступне близьке до попереднього),
тож середні за хвилину дрейфують і час від часу виходять за межі з alerts_conditions.csv.
Із незалежними рівномірними випадковими значеннями середнє завжди було б біля центру діапазону.

    python sensor_producer.py                  # нескінченно, раз на 2 с
    python sensor_producer.py --interval 1 --count 60
"""

import argparse
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from configs import HUMIDITY_RANGE, TEMPERATURE_RANGE, TOPIC_SENSORS, kafka_config

TEMPERATURE_STEP = 1.5
HUMIDITY_STEP = 4.0


def parse_args():
    parser = argparse.ArgumentParser(description="Building sensor simulator")
    parser.add_argument("--interval", type=float, default=2.0, help="секунд між вимірюваннями")
    parser.add_argument("--count", type=int, default=0, help="кількість повідомлень (0 = без обмеження)")
    return parser.parse_args()


def drift(value, step, bounds):
    low, high = bounds
    return min(high, max(low, value + random.uniform(-step, step)))


def main():
    args = parse_args()
    sensor_id = random.randint(1000, 9999)
    temperature = random.uniform(*TEMPERATURE_RANGE)
    humidity = random.uniform(*HUMIDITY_RANGE)

    producer = KafkaProducer(**kafka_config())

    print(f"Sensor {sensor_id} started -> topic '{TOPIC_SENSORS}'")
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            temperature = drift(temperature, TEMPERATURE_STEP, TEMPERATURE_RANGE)
            humidity = drift(humidity, HUMIDITY_STEP, HUMIDITY_RANGE)
            data = {
                "id": sensor_id,
                "temperature": round(temperature, 2),
                "humidity": round(humidity, 2),
                "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            }
            future = producer.send(
                TOPIC_SENSORS,
                key=str(sensor_id).encode("utf-8"),
                value=json.dumps(data).encode("utf-8"),
            )
            future.get(timeout=10)  # виняток, якщо брокер не підтвердив запис
            sent += 1
            print(f"[{sent}] sent: {data}")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.close()
        print(f"Sensor {sensor_id}: {sent} messages sent.")


if __name__ == "__main__":
    main()
