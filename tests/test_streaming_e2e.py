"""Runs the real streaming job (file source, availableNow trigger) end to end."""
import json

from txnstream.job import start
from txnstream.producer import FRAUD_CARDS, generate
from txnstream.schema import TXN_SCHEMA


def test_streaming_job_end_to_end(spark, tmp_path):
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    rows = generate(n_normal=1200, seed=21)
    for i in range(0, len(rows), 250):  # several files -> several micro-batches
        (incoming / f"batch-{i:05d}.json").write_text("\n".join(json.dumps(r) for r in rows[i:i + 250]))

    src = spark.readStream.schema(TXN_SCHEMA).option("maxFilesPerTrigger", 1).json(str(incoming))
    out = tmp_path / "lake"
    for q in start(src, str(out), available_now=True):
        q.awaitTermination(300)
        assert q.exception() is None

    bronze = spark.read.parquet(str(out / "bronze/transactions"))
    valid = {r["txn_id"] for r in rows if not r["txn_id"].startswith("bad-")}
    assert bronze.count() == len(valid)  # deduplicated across micro-batches

    fired = set()
    for rule in FRAUD_CARDS:
        df = spark.read.parquet(str(out / "alerts" / rule))
        fired |= {(r.card_id, r.rule) for r in df.collect()}
    assert fired == {(card, rule) for rule, card in FRAUD_CARDS.items()}

    mart = spark.read.parquet(str(out / "marts/merchant_minute"))
    assert mart.count() > 0
