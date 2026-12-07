import json
import threading
import time
import uuid
from collections import Counter, deque
from functools import lru_cache
from typing import Optional

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from kafka import KafkaConsumer, KafkaProducer
from pydantic import create_model

from mushroom import config as C

latest = deque(maxlen=50)
totals = Counter()

observation_fields = {}
for c in C.NUMERIC_FEATURES:
    observation_fields[c] = (float, ...)
for c in C.CATEGORICAL_FEATURES:
    observation_fields[c] = (Optional[str], None)
Observation = create_model("Observation", **observation_fields)


def consume() -> None:
    """Działa w tle: czyta wyniki z Kafki, trzyma ostatnie 50 i liczy statystyki.
    Jak Kafka nie odpowiada, próbuje znowu co 5 s."""
    while True:
        try:
            consumer = KafkaConsumer(C.TOPIC_PREDICTIONS, bootstrap_servers=C.KAFKA_BOOTSTRAP)
            for message in consumer:
                prediction = json.loads(message.value)
                latest.appendleft(prediction)
                totals["events"] += 1
                totals[prediction["decision"]] += 1

                was_poisonous = prediction.get("true_class") == "p"
                said_edible = prediction["decision"] != "NIE_JESC"
                if was_poisonous and said_edible:
                    totals["missed_poisonous"] += 1
        except Exception as exc:
            print(f"Kafka consumer error, retrying in 5 s: {exc}")
            time.sleep(5)


@lru_cache(maxsize=1)
def producer() -> KafkaProducer:
    """Jeden wspólny producer, tworzony dopiero przy pierwszym wysłaniu, a nie przy starcie."""
    return KafkaProducer(bootstrap_servers=C.KAFKA_BOOTSTRAP)


app = FastAPI(title="Mushroom Big Data API")
threading.Thread(target=consume, daemon=True).start()


@app.get("/api/schema")
def schema() -> dict:
    """Opis pól formularza dla strony: etykiety i możliwe wartości."""
    numeric = {c: C.FEATURE_LABELS[c] for c in C.NUMERIC_FEATURES}
    categorical = {}
    for c in C.CATEGORICAL_FEATURES:
        categorical[c] = {"label": C.FEATURE_LABELS[c], "options": C.CODEBOOK[c]}
    return {"numeric": numeric, "categorical": categorical}


@app.get("/api/predictions")
def predictions() -> dict:
    return {"totals": dict(totals), "latest": list(latest)}


@app.post("/api/observations")
def submit(observation: Observation) -> dict:
    """Wrzuca grzyba z formularza do Kafki i oddaje event_id, po którym strona znajdzie swój wynik."""
    event = {"event_id": str(uuid.uuid4()), "true_class": None}
    event.update(observation.model_dump())
    record = json.dumps(event).encode("utf-8")
    sent = producer().send(C.TOPIC_OBSERVATIONS, record)
    sent.get(timeout=10)
    return {"event_id": event["event_id"]}


app.mount("/", StaticFiles(directory=C.PROJECT_ROOT / "frontend", html=True))
