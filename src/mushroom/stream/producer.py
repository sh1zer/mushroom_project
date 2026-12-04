import argparse
import csv
import json
import random
import time
import uuid

from kafka import KafkaProducer

from mushroom import config as C


def load_rows() -> list:
    """Wczytuje cały CSV do listy słowników, z nazwami kolumn jak w reszcie projektu."""
    rows = []
    with open(C.DATASET_CSV, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter=";"):
            renamed = {key.replace("-", "_"): value for key, value in row.items()}
            rows.append(renamed)
    return rows


def to_event(row: dict) -> dict:
    """Robi z wiersza CSV wiadomość do Kafki: cechy grzyba plus event_id i prawdziwa klasa."""
    numeric = {c: float(row[c]) for c in C.NUMERIC_FEATURES}
    categorical = {c: row[c] if row[c] != "" else None for c in C.CATEGORICAL_FEATURES}
    return {"event_id": str(uuid.uuid4()), "true_class": row["class"], **numeric, **categorical}


def main() -> None:
    parser = argparse.ArgumentParser(description="Wysyła losowe rekordy z secondary_data.csv do Kafki")
    parser.add_argument("--rate", type=float, default=5.0, help="zdarzeń na sekundę")
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()

    rows = load_rows()
    producer = KafkaProducer(bootstrap_servers=C.KAFKA_BOOTSTRAP)
    for i in range(args.limit):
        event = to_event(random.choice(rows))
        record = json.dumps(event).encode("utf-8")
        producer.send(C.TOPIC_OBSERVATIONS, record)
        if (i + 1) % 100 == 0:
            print(f"sent {i + 1}")
        time.sleep(1 / args.rate)
    producer.flush()


if __name__ == "__main__":
    main()
