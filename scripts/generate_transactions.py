import json
import uuid
import random
import pathlib
from datetime import datetime, timedelta, timezone
from avro.schema import Parse

SCHEMA_PATH = (
    pathlib.Path(__file__).resolve().parents[1] / "contracts" / "transactions_v1.avsc"
)
RAW_DIR = pathlib.Path(__file__).resolve().parents[1] / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)
schema = Parse(open(SCHEMA_PATH, "r", encoding="utf-8").read())

users = [f"u{i:04d}" for i in range(500)]
merchants = [f"m{i:04d}" for i in range(120)]
channels = ["POS", "WEB", "APP"]
mccs = ["5411", "5732", "5999", "5812", "5942", "5311"]


def synth(n=5000, start=None):
    start = start or datetime.now(timezone.utc) - timedelta(days=1)
    for _ in range(n):
        t = start + timedelta(seconds=random.randint(0, 24 * 3600))
        rec = {
            "transaction_id": str(uuid.uuid4()),
            "user_id": random.choice(users),
            "merchant_id": random.choice(merchants),
            "amount": round(max(0.5, random.expovariate(1 / 60)), 2),
            "currency": "USD",
            "timestamp_ms": int(t.timestamp() * 1000),
            "channel": random.choice(channels),
            "device_id": random.choice([None, f"d{random.randint(1,2000):04d}"]),
            "ip": None,  # we’ll hash later in ETL
            "lat": None,
            "lon": None,
            "mcc": random.choice(mccs),
            "is_authorized": random.random() > 0.02,
            "label_is_fraud": None,  # backfilled later
        }
        yield rec


def write_jsonl(path, rows):
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    out = (
        RAW_DIR
        / f"transactions_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.jsonl"
    )
    write_jsonl(out, synth(10000))
    print(f"Wrote {out}")
