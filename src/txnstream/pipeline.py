"""Pure DataFrame transformations. Every function works on both batch and
streaming DataFrames, so the same code is unit-tested on small batches and
run continuously in production."""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .schema import ALERT_COLUMNS, TXN_SCHEMA


@dataclass(frozen=True)
class RuleConfig:
    watermark: str = "10 minutes"
    velocity_window: str = "5 minutes"
    velocity_min_txns: int = 5
    card_test_window: str = "10 minutes"
    card_test_max_amount: float = 2.0
    card_test_min_txns: int = 3
    travel_window: str = "30 minutes"
    high_amount: float = 5000.0
    high_amount_ecom: float = 2000.0


# --- ingestion ----------------------------------------------------------------

def parse_kafka(raw: DataFrame) -> DataFrame:
    """Kafka records (binary `value`) -> typed transactions plus Kafka metadata.
    Malformed JSON becomes a row with null fields and is dropped by `validate`."""
    return (raw.select(F.from_json(F.col("value").cast("string"), TXN_SCHEMA).alias("t"),
                       F.col("timestamp").alias("kafka_ts"), "partition", "offset")
               .select("t.*", "kafka_ts", "partition", "offset"))


def validate(txns: DataFrame) -> DataFrame:
    """Drop records that would poison downstream aggregates."""
    return txns.where(
        F.col("txn_id").isNotNull() & F.col("card_id").isNotNull() & F.col("event_time").isNotNull()
        & (F.col("amount") > 0) & F.col("channel").isin("pos", "ecom", "atm")
    )


def deduplicate(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """At-least-once producers can resend: keep the first copy of each txn_id.

    Streaming: dedupe within the event-time watermark, so state stays bounded
    (a plain dropDuplicates would remember every txn_id forever). The watermark
    set here is also what the downstream windowed rules rely on.
    Batch: a plain dropDuplicates (Spark only supports the watermark variant on streams).
    """
    if txns.isStreaming:
        return txns.withWatermark("event_time", cfg.watermark).dropDuplicatesWithinWatermark(["txn_id"])
    return txns.dropDuplicates(["txn_id"])


# --- fraud rules --------------------------------------------------------------

def _windowed(txns: DataFrame, duration: str) -> DataFrame:
    # The input already carries the event-time watermark (set once in `deduplicate`),
    # which is what lets these aggregations emit in append mode and expire state.
    return txns.groupBy(F.window("event_time", duration).alias("w"), "card_id")


def _alert(df: DataFrame, rule: str, detail: Column) -> DataFrame:
    return df.select(F.lit(rule).alias("rule"), "card_id",
                     F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                     "txn_count", F.round("total_amount", 2).alias("total_amount"),
                     detail.alias("detail"))


def velocity_alerts(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Burst of transactions on one card inside a short window."""
    agg = _windowed(txns, cfg.velocity_window).agg(
        F.count("*").alias("txn_count"), F.sum("amount").alias("total_amount"))
    return _alert(agg.where(F.col("txn_count") >= cfg.velocity_min_txns), "velocity",
                  F.concat(F.col("txn_count"), F.lit(f" txns in {cfg.velocity_window}")))


def card_testing_alerts(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Several tiny e-commerce charges: a stolen card being probed before a big purchase."""
    small = txns.where((F.col("amount") <= cfg.card_test_max_amount) & (F.col("channel") == "ecom"))
    agg = _windowed(small, cfg.card_test_window).agg(
        F.count("*").alias("txn_count"), F.sum("amount").alias("total_amount"),
        F.collect_set("merchant_id").alias("merchants"))
    return _alert(agg.where(F.col("txn_count") >= cfg.card_test_min_txns), "card_testing",
                  F.concat_ws(" ", F.lit("probing merchants:"), F.array_join(F.array_sort("merchants"), ",")))


def impossible_travel_alerts(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Card-present use in two countries within a window too short to travel."""
    present = txns.where(F.col("channel").isin("pos", "atm"))
    agg = _windowed(present, cfg.travel_window).agg(
        F.count("*").alias("txn_count"), F.sum("amount").alias("total_amount"),
        F.collect_set("country").alias("countries"))
    return _alert(agg.where(F.size("countries") >= 2), "impossible_travel",
                  F.concat_ws(" ", F.lit("countries:"), F.array_join(F.array_sort("countries"), ",")))


def high_amount_alerts(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Stateless per-transaction threshold (lower for card-not-present)."""
    hit = txns.where((F.col("amount") >= cfg.high_amount)
                     | ((F.col("channel") == "ecom") & (F.col("amount") >= cfg.high_amount_ecom)))
    return hit.select(F.lit("high_amount").alias("rule"), "card_id",
                      F.col("event_time").alias("window_start"), F.col("event_time").alias("window_end"),
                      F.lit(1).cast("long").alias("txn_count"), F.round("amount", 2).alias("total_amount"),
                      F.concat_ws(" ", F.lit("txn"), "txn_id", F.lit("via"), "channel").alias("detail"))


RULES = {
    "velocity": velocity_alerts,
    "card_testing": card_testing_alerts,
    "impossible_travel": impossible_travel_alerts,
    "high_amount": high_amount_alerts,
}


def all_alerts(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Union of every rule. For batch use and tests; streaming runs one query per rule."""
    out = None
    for fn in RULES.values():
        df = fn(txns, cfg).select(*ALERT_COLUMNS)
        out = df if out is None else out.unionByName(df)
    return out  # type: ignore[return-value]


# --- data mart ----------------------------------------------------------------

def merchant_minute_mart(txns: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Per-merchant, per-minute volume and approval rate for self-service dashboards."""
    agg = (txns.groupBy(F.window("event_time", "1 minute").alias("w"), "merchant_id", "merchant_category")
               .agg(F.count("*").alias("txn_count"),
                    F.round(F.sum("amount"), 2).alias("gross_amount"),
                    F.sum(F.when(F.col("status") == "APPROVED", 1).otherwise(0)).alias("approved")))
    return agg.select(F.col("w.start").alias("minute"), "merchant_id", "merchant_category", "txn_count",
                      "gross_amount", F.round(F.col("approved") / F.col("txn_count"), 4).alias("approval_rate"))
