"""Кроки 2-5. Spark Structured Streaming: середні значення у ковзному вікні та алерти.

1. Читає потік вимірювань з Kafka-топіку building_sensors.
2. Рахує середню температуру й вологість у ковзному вікні
   (довжина 1 хв, крок 30 с, watermark 10 с).
3. Зчитує критерії алертів з alerts_conditions.csv.
4. Робить cross join середніх з критеріями і залишає лише ті пари, що підпадають під умову
   (-999 означає, що межа для цього алерту не використовується).
5. Записує алерти у вихідний Kafka-топік alerts.

    python alerts_streaming.py                         # output mode append (за замовчуванням)
    python alerts_streaming.py --output-mode update    # алерти без очікування закриття вікна
"""

import argparse
import os
import sys

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from configs import (
    ALERTS_CONDITIONS_PATH,
    TRIGGER_INTERVAL,
    CHECKPOINT_DIR,
    SLIDE_DURATION,
    TOPIC_ALERTS,
    TOPIC_SENSORS,
    WATERMARK_DELAY,
    WINDOW_DURATION,
    spark_kafka_options,
)

NOT_USED = -999

SENSOR_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("timestamp", StringType()),
])

CONDITIONS_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("humidity_min", DoubleType()),
    StructField("humidity_max", DoubleType()),
    StructField("temperature_min", DoubleType()),
    StructField("temperature_max", DoubleType()),
    StructField("code", StringType()),
    StructField("message", StringType()),
])


def parse_args():
    parser = argparse.ArgumentParser(description="Spark streaming alerts for building sensors")
    parser.add_argument(
        "--output-mode", choices=["append", "update"], default="append",
        help="append: один алерт на вікно після його закриття; update: алерт при кожній зміні середнього",
    )
    parser.add_argument(
        "--starting-offsets", choices=["latest", "earliest"], default="latest",
        help="з якого місця читати building_sensors при першому запуску",
    )
    return parser.parse_args()


def create_spark():
    # Python-воркери Spark мають запускатись тим самим інтерпретатором (venv), а не системним python3
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # Конектор Kafka тієї ж версії, що й встановлений pyspark (Scala 2.13 для Spark 4.x)
    kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    spark = (
        SparkSession.builder
        .appName("BuildingSensorsAlerts")
        .master("local[*]")
        .config("spark.jars.packages", kafka_package)
        .config("spark.sql.shuffle.partitions", "4")
        # AQE у стрімінгу не підтримується, Spark вимикає його з попередженням на кожен батч
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_sensors(spark, starting_offsets):
    raw = (
        spark.readStream
        .format("kafka")
        .options(**spark_kafka_options())
        .option("subscribe", TOPIC_SENSORS)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 500)
        .load()
    )
    return (
        raw.select(F.from_json(F.col("value").cast("string"), SENSOR_SCHEMA).alias("data"))
        .select("data.*")
        # try_to_timestamp дає null замість винятку на некоректному рядку, і dropna відкидає запис
        .withColumn("timestamp", F.try_to_timestamp("timestamp"))
        .dropna(subset=["timestamp", "temperature", "humidity"])
    )


def aggregate(sensors):
    """Крок 2: середні значення в ковзному вікні з watermark."""
    return (
        sensors
        .withWatermark("timestamp", WATERMARK_DELAY)
        .groupBy(F.window("timestamp", WINDOW_DURATION, SLIDE_DURATION))
        .agg(
            # Округлення до 2 знаків, щоб межі порівнювались з тим самим значенням, що йде в алерт
            # (інакше середнє 40.00 може стати 39.99999999999999 і не потрапити під умову ">= 40")
            F.round(F.avg("temperature"), 2).alias("t_avg"),
            F.round(F.avg("humidity"), 2).alias("h_avg"),
        )
    )


def read_conditions(spark):
    """Крок 3: параметри алертів з CSV (змінюються без перевидання коду)."""
    return spark.read.csv(str(ALERTS_CONDITIONS_PATH), header=True, schema=CONDITIONS_SCHEMA)


def within(value_col, low_col, high_col):
    """value в [low, high]; межа зі значенням -999 не перевіряється."""
    low_ok = (F.col(low_col) == NOT_USED) | (F.col(value_col) >= F.col(low_col))
    high_ok = (F.col(high_col) == NOT_USED) | (F.col(value_col) <= F.col(high_col))
    return low_ok & high_ok


def detect_alerts(averages, conditions):
    """Крок 4: cross join середніх з усіма умовами + фільтрація."""
    return (
        averages.crossJoin(F.broadcast(conditions))
        .where(within("t_avg", "temperature_min", "temperature_max"))
        .where(within("h_avg", "humidity_min", "humidity_max"))
        .select(
            F.col("window"),
            F.col("t_avg"),
            F.col("h_avg"),
            F.col("code"),
            F.col("message"),
            F.current_timestamp().alias("timestamp"),
        )
    )


def write_alerts(alerts, output_mode):
    """Крок 5: запис алертів у Kafka. Ключ = код алерту, значення = JSON."""
    kafka_messages = alerts.select(
        F.col("code").alias("key"),
        F.to_json(F.struct("window", "t_avg", "h_avg", "code", "message", "timestamp")).alias("value"),
    )
    return (
        kafka_messages.writeStream
        .queryName("alerts_to_kafka")
        .format("kafka")
        .options(**spark_kafka_options())
        .option("topic", TOPIC_ALERTS)
        .option("checkpointLocation", str(CHECKPOINT_DIR / f"alerts_{output_mode}"))
        .outputMode(output_mode)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def show_on_console(df, name, output_mode):
    """Дубль на консоль для наочності (скриншоти)."""
    return (
        df.writeStream
        .queryName(name)
        .format("console")
        .option("truncate", False)
        .option("numRows", 50)
        .outputMode(output_mode)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def main():
    args = parse_args()
    if not os.getenv("JAVA_HOME"):
        print("Warning: JAVA_HOME is not set; Spark needs Java 17 or 21.", file=sys.stderr)

    spark = create_spark()

    conditions = read_conditions(spark)
    print("Alert conditions:")
    conditions.show(truncate=False)

    sensors = read_sensors(spark, args.starting_offsets)
    averages = aggregate(sensors)
    alerts = detect_alerts(averages, conditions)

    write_alerts(alerts, args.output_mode)
    show_on_console(averages, "averages", "update")
    show_on_console(alerts, "alerts", args.output_mode)

    print(f"Streaming '{TOPIC_SENSORS}' -> '{TOPIC_ALERTS}' (output mode: {args.output_mode}). Ctrl+C to stop.")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
