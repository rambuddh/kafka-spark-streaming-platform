"""Synthetic card-transaction generator with labelled fraud scenarios.

  python -m txnstream.producer --out-dir data/incoming          # JSON files (no Kafka needed)
  python -m txnstream.producer --kafka localhost:9092           # publish to Kafka
"""
from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

CATEGORIES = ["grocery", "fuel", "electronics", "travel", "restaurants", "fashion", "pharmacy"]
COUNTRIES = ["AE", "AE", "AE", "AE", "SA", "IN", "GB"]  # home countries, AE-heavy

# Card ids of injected scenarios, so tests and demos can check the right alerts fire.
FRAUD_CARDS = {
    "velocity": "card-fraud-velocity",
    "card_testing": "card-fraud-testing",
    "impossible_travel": "card-fraud-travel",
    "high_amount": "card-fraud-bigticket",
}


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _txn(rng: random.Random, card: str, ts: datetime, *, amount: float, country: str, channel: str,
         merchant: str | None = None, category: str | None = None) -> dict:
    return {
        "txn_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "card_id": card,
        "customer_id": "cust-" + card.split("-")[-1],
        "merchant_id": merchant or f"m-{rng.randint(1, 60):03d}",
        "merchant_category": category or rng.choice(CATEGORIES),
        "amount": round(amount, 2),
        "currency": "AED" if country == "AE" else "USD",
        "country": country,
        "channel": channel,
        "status": "APPROVED" if rng.random() > 0.03 else "DECLINED",
        "event_time": _iso(ts),
    }


def generate(n_normal: int = 2000, start: datetime | None = None, minutes: int = 120, seed: int = 7,
             duplicate_rate: float = 0.02, malformed: int = 5, scenarios: bool = True) -> list[dict]:
    """Normal traffic + injected fraud patterns + duplicates + malformed records, sorted by time.

    Normal cards are tuned to never trip the default rules: a fixed home country,
    amounts between 3 and 1500, a handful of transactions spread over the period.
    """
    rng = random.Random(seed)
    start = start or datetime.now(timezone.utc) - timedelta(minutes=minutes)
    cards = [(f"card-{i:05d}", rng.choice(COUNTRIES)) for i in range(max(1, n_normal // 4))]
    out = []
    for _ in range(n_normal):
        card, home = rng.choice(cards)
        ts = start + timedelta(seconds=rng.uniform(0, minutes * 60))
        amount = min(1500.0, max(3.0, rng.lognormvariate(3.8, 0.9)))
        out.append(_txn(rng, card, ts, amount=amount, country=home, channel=rng.choice(["pos", "pos", "ecom", "atm"])))

    if scenarios:
        mid = start + timedelta(minutes=minutes // 2)
        base = mid.replace(second=0, microsecond=0)  # align bursts inside one window
        for k in range(7):  # 7 POS txns in ~3 minutes
            out.append(_txn(rng, FRAUD_CARDS["velocity"], base + timedelta(seconds=25 * k),
                            amount=rng.uniform(80, 400), country="AE", channel="pos"))
        for k in range(4):  # tiny e-com probes at different merchants
            out.append(_txn(rng, FRAUD_CARDS["card_testing"], base + timedelta(minutes=1, seconds=40 * k),
                            amount=rng.uniform(0.5, 1.99), country="AE", channel="ecom", merchant=f"m-9{k}0"))
        out.append(_txn(rng, FRAUD_CARDS["impossible_travel"], base + timedelta(minutes=2),
                        amount=120, country="AE", channel="pos"))
        out.append(_txn(rng, FRAUD_CARDS["impossible_travel"], base + timedelta(minutes=14),
                        amount=900, country="GB", channel="atm"))
        out.append(_txn(rng, FRAUD_CARDS["high_amount"], base + timedelta(minutes=3),
                        amount=7450, country="AE", channel="pos", category="electronics"))

    dupes = [dict(t) for t in rng.sample(out, int(len(out) * duplicate_rate))]
    bad = [{"txn_id": f"bad-{i}", "amount": -1, "channel": "pos", "event_time": _iso(start)} for i in range(malformed)]
    return sorted(out + dupes + bad, key=lambda t: t["event_time"])


def _batches(rows: list[dict], size: int):
    for i in range(0, len(rows), size):
        yield rows[i:i + size]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="txnstream.producer")
    p.add_argument("--n", type=int, default=2000)
    p.add_argument("--batch", type=int, default=200)
    p.add_argument("--delay", type=float, default=0.0, help="seconds between batches")
    p.add_argument("--seed", type=int, default=7)
    dest = p.add_mutually_exclusive_group(required=True)
    dest.add_argument("--out-dir")
    dest.add_argument("--kafka", metavar="BOOTSTRAP")
    p.add_argument("--topic", default="transactions")
    a = p.parse_args(argv)

    rows = generate(a.n, seed=a.seed)
    if a.out_dir:
        d = Path(a.out_dir)
        d.mkdir(parents=True, exist_ok=True)
        for i, batch in enumerate(_batches(rows, a.batch)):
            tmp = d / f".batch-{i:05d}.json.tmp"
            tmp.write_text("\n".join(json.dumps(r) for r in batch) + "\n", encoding="utf-8")
            tmp.rename(d / f"batch-{i:05d}.json")  # atomic publish for the file source
            time.sleep(a.delay)
    else:
        from kafka import KafkaProducer  # pip install ".[kafka]"
        producer = KafkaProducer(bootstrap_servers=a.kafka, acks="all", linger_ms=20,
                                 key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())
        for batch in _batches(rows, a.batch):
            for r in batch:
                producer.send(a.topic, key=str(r.get("card_id", "")), value=r)  # key = card: per-card ordering
            producer.flush()
            time.sleep(a.delay)
    print(f"produced {len(rows)} records")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
