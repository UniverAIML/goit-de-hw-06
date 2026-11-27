"""Перевірка: читає вихідний топік alerts і виводить сповіщення на екран."""

import json

from kafka import KafkaConsumer

from configs import MY_NAME, TOPIC_ALERTS, kafka_config


def main():
    consumer = KafkaConsumer(
        TOPIC_ALERTS,
        **kafka_config(),
        group_id=f"{MY_NAME}_hw6_alerts_consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    print(f"Subscribed to '{TOPIC_ALERTS}'...")
    try:
        for message in consumer:
            alert = json.loads(message.value.decode("utf-8"))
            window = alert["window"]
            print(
                f"[{alert['code']}] {window['start']} .. {window['end']}  "
                f"t_avg={alert['t_avg']:6.2f}  h_avg={alert['h_avg']:6.2f}  {alert['message']}"
            )
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
