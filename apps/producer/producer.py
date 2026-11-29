"""Генератор кликов: ~5% дублей (повторная отправка), ~10% опозданий до 15 минут, порядок перемешан."""
import json, random, time, uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

p = KafkaProducer(bootstrap_servers="kafka:9092",
                  key_serializer=lambda k: str(k).encode(),
                  value_serializer=lambda v: json.dumps(v).encode())
TYPES = ["view"] * 7 + ["add_to_cart"] * 2 + ["purchase"]
sent = 0
while True:
    now = datetime.now(timezone.utc)
    lag = timedelta(minutes=random.uniform(1, 15)) if random.random() < 0.10 else timedelta(seconds=random.uniform(0, 5))
    et = random.choice(TYPES)
    ev = {"event_id": str(uuid.uuid4()), "user_id": random.randint(1, 4), "event_type": et,
          "amount": round(random.uniform(100, 5000), 2) if et == "purchase" else 0.0,
          "event_ts": (now - lag).isoformat()}
    p.send("clicks", key=ev["user_id"], value=ev)
    if random.random() < 0.05:           # дубль: устройство не получило ack и отправило снова
        p.send("clicks", key=ev["user_id"], value=ev)
    sent += 1
    if sent % 100 == 0:
        print(f"sent {sent}", flush=True)
    time.sleep(0.2)
