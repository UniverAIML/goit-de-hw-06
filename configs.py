"""Спільні налаштування: підключення до Kafka, імена топіків, параметри генерації.

Підключення можна змінити через змінні оточення, не редагуючи код:
    KAFKA_BOOTSTRAP_SERVERS   (за замовчуванням localhost:9092)
    KAFKA_USERNAME / KAFKA_PASSWORD   якщо задані, вмикається SASL_PLAINTEXT + PLAIN
"""

import os
from pathlib import Path

MY_NAME = "dmytro_sherstobitov"

TOPIC_SENSORS = f"{MY_NAME}_building_sensors"
TOPIC_ALERTS = f"{MY_NAME}_alerts"
ALL_TOPICS = [TOPIC_SENSORS, TOPIC_ALERTS]

BASE_DIR = Path(__file__).resolve().parent
ALERTS_CONDITIONS_PATH = BASE_DIR / "alerts_conditions.csv"
CHECKPOINT_DIR = BASE_DIR / "checkpoints"

# Межі, в яких датчик генерує значення
TEMPERATURE_RANGE = (20, 50)
HUMIDITY_RANGE = (10, 90)

# Параметри вікна (крок 2 завдання)
WINDOW_DURATION = "1 minute"
SLIDE_DURATION = "30 seconds"
WATERMARK_DELAY = "10 seconds"

# Як часто Spark запускає мікробатч
TRIGGER_INTERVAL = "10 seconds"


def bootstrap_servers():
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def kafka_config():
    """Параметри для kafka-python: producer, consumer, admin client."""
    config = {"bootstrap_servers": bootstrap_servers().split(",")}
    username = os.getenv("KAFKA_USERNAME")
    if username:
        config.update(
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username=username,
            sasl_plain_password=os.getenv("KAFKA_PASSWORD", ""),
        )
    return config


def spark_kafka_options():
    """Ті самі параметри у форматі опцій Spark Kafka source/sink."""
    options = {"kafka.bootstrap.servers": bootstrap_servers()}
    username = os.getenv("KAFKA_USERNAME")
    if username:
        password = os.getenv("KAFKA_PASSWORD", "")
        options.update({
            "kafka.security.protocol": "SASL_PLAINTEXT",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{username}" password="{password}";'
            ),
        })
    return options
