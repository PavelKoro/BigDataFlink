import csv
import json
import os
import re
import time
from pathlib import Path

from confluent_kafka import Producer

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "pet_sales_json")
DELAY = float(os.getenv("SEND_DELAY_MS", "10")) / 1000


def number_in_name(path):
    found = re.search(r"\d+", path.name)
    return int(found.group()) if found else 0

files = sorted(DATA_DIR.glob("MOCK_DATA*.csv"), key=number_in_name)
print(f"Файлов: {len(files)}, топик {TOPIC} на {BOOTSTRAP}, пауза {DELAY * 1000:.0f} мс", flush=True)

producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
event_id = 0
started = time.time()

for path in files:
    with path.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            event_id += 1
            row["event_id"] = event_id
            producer.produce(TOPIC, key=str(event_id), value=json.dumps(row, ensure_ascii=False).encode("utf-8"))
            producer.poll(0)
            if event_id % 1000 == 0:
                print(f"  отправлено {event_id} (последний файл: {path.name})", flush=True)
            time.sleep(DELAY)

not_delivered = producer.flush(60)
print(f"Итог: отправлено {event_id} сообщений за {time.time() - started:.0f} с, не доставлено {not_delivered}", flush=True)
