import json

from pyspark.sql import Row

from txnstream.pipeline import (RuleConfig, all_alerts, deduplicate, merchant_minute_mart, parse_kafka,
                                validate)
from txnstream.producer import FRAUD_CARDS


def clean_df(txns):
    return deduplicate(validate(txns))


def test_validate_and_dedupe_counts(txns, rows):
    valid_ids = {r["txn_id"] for r in rows if not r["txn_id"].startswith("bad-")}
    clean = clean_df(txns)
    assert clean.count() == len(valid_ids)
    assert clean.select("txn_id").distinct().count() == len(valid_ids)


def test_each_scenario_raises_exactly_its_rule_and_nothing_else(txns):
    alerts = all_alerts(clean_df(txns)).collect()
    fired = {(a.card_id, a.rule) for a in alerts}
    assert fired == {(card, rule) for rule, card in FRAUD_CARDS.items()}


def test_alert_details(txns):
    by_rule = {a.rule: a for a in all_alerts(clean_df(txns)).collect()}
    assert by_rule["velocity"].txn_count == 7
    assert by_rule["card_testing"].detail == "probing merchants: m-900,m-910,m-920,m-930"
    assert by_rule["impossible_travel"].detail == "countries: AE,GB"
    assert by_rule["high_amount"].total_amount == 7450.0


def test_thresholds_are_configurable(txns):
    strict = RuleConfig(velocity_min_txns=8)
    rules = {a.rule for a in all_alerts(clean_df(txns), strict).collect()}
    assert "velocity" not in rules


def test_parse_kafka_drops_malformed(spark):
    good = {"txn_id": "t1", "card_id": "c1", "amount": 10.0, "channel": "pos",
            "event_time": "2026-01-01T10:00:00.000Z", "merchant_id": "m"}
    raw = spark.createDataFrame([
        Row(value=bytearray(json.dumps(good).encode()), timestamp=None, partition=0, offset=1),
        Row(value=bytearray(b"{not json"), timestamp=None, partition=0, offset=2),
    ], "value binary, timestamp timestamp, partition int, offset long")
    parsed = parse_kafka(raw)
    assert parsed.count() == 2
    assert [r.txn_id for r in validate(parsed).collect()] == ["t1"]


def test_merchant_mart_reconciles_with_clean_data(txns):
    clean = clean_df(txns)
    mart = merchant_minute_mart(clean)
    total = mart.groupBy().sum("txn_count").first()[0]
    assert total == clean.count()
    rates = [r.approval_rate for r in mart.select("approval_rate").collect()]
    assert all(0 <= x <= 1 for x in rates)
