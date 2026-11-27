# goit-de-hw-06

Spark Structured Streaming: середні показники датчиків у ковзному вікні та алерти за умовами з CSV.

## Як працює

1. [sensor_producer.py](sensor_producer.py) надсилає в `building_sensors` дані датчика: `id`, `temperature`, `humidity`, `timestamp`.
2. [alerts_streaming.py](alerts_streaming.py) рахує середні `t_avg` і `h_avg` у ковзному вікні: 1 хв, крок 30 с, watermark 10 с.
3. Умови алертів зчитуються з [alerts_conditions.csv](alerts_conditions.csv). `-999` означає, що межа не використовується.
4. Середні проходять cross join з умовами, далі фільтр за межами.
5. Алерти записуються в топік `alerts` у форматі JSON:

```json
{"window":{"start":"2026-11-27T15:20:30.000-07:00","end":"2026-11-27T15:21:30.000-07:00"},"t_avg":44.54,"h_avg":60.52,"code":"104","message":"It's too hot","timestamp":"2026-11-27T15:21:41.863-07:00"}
```

## Запуск

```bash
pip install -r requirements.txt

python create_topics.py
python alerts_streaming.py
python alerts_consumer.py
python sensor_producer.py --interval 1   # датчик №1
python sensor_producer.py --interval 1   # датчик №2
```

## Скриншоти

### 1. Два датчики одночасно надсилають дані в building_sensors

![Sensors](screenshots/1_sensors.png)

### 2. Середні у вікні та алерти (консоль Spark)

![Spark](screenshots/2_spark.png)

### 3. Алерти з вихідного топіку alerts

![Alerts](screenshots/3_alerts.png)

### 4. Вміст топіку alerts (Kafka CLI)

![Kafka topic](screenshots/4_kafka_topic.png)
