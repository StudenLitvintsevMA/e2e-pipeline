import os
import json
import time
import uuid
import random
from datetime import datetime, timezone

import numpy as np
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("TOPIC", "events")
MODE = os.getenv("MODE", "normal")
RPS = float(os.getenv("RPS", "50"))

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=5
)

EVENTS = ["page_view", "add_to_cart", "checkout_start", "purchase"]
COUNTRIES = ["FR", "DE", "ES", "IT", "PL"]
DEVICES = ["desktop", "mobile"]
START_TS = time.time()

SPIKE_EVERY = int(os.getenv("SPIKE_EVERY", "120"))        # раз в N секунд
SPIKE_DURATION = int(os.getenv("SPIKE_DURATION", "15"))   # длительность пика, сек
SPIKE_MULT = float(os.getenv("SPIKE_MULT", "4"))          # во сколько раз увеличить RPS

def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

while True:
    burst = 1
    if MODE == "auto":
        t = int(time.time() - START_TS)
        if (t % SPIKE_EVERY) < SPIKE_DURATION:
            burst = SPIKE_MULT
    elif MODE == "peak":
    	 burst = 4 if random.random() < 0.2 else 1
    for _ in range(int(RPS / 10 * burst)):
        event = {
            "ts": now(),
            "event_type": random.choice(EVENTS),
            "user_id": random.randint(1, 20000),
            "session_id": str(uuid.uuid4()),
            "product_id": random.randint(1, 5000),
            "price": round(random.random() * 200, 2),
            "country": random.choice(COUNTRIES),
            "device": random.choice(DEVICES),
            "utm_source": random.choice(["google", "direct", "newsletter"]),
            "latency_ms": int(np.random.lognormal(mean=4.5, sigma=0.4)),
            "status_code": 200 if random.random() > 0.02 else 500,
        }
        producer.send(TOPIC, event)

    producer.flush()
    time.sleep(0.1)
