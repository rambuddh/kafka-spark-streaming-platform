"""Streaming job: source -> validate -> dedupe -> bronze, fraud alerts, data mart.

  python -m txnstream.job --source files:data/incoming --out data/lake --available-now
  python -m txnstream.job --source kafka://localhost:9092/transactions --out data/lake
  (on Databricks: --format delta --out /Volumes/<cat>/<schema>/<vol>/lake, or point at UC tables)
"""
from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from .pipeline import RULES, RuleConfig, deduplicate, merchant_minute_mart, parse_kafka, validate
from .schema import ALERT_COLUMNS, TXN_SCHEMA

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def build_spark(app: str = "txnstream", kafka: bool = False) -> SparkSession:
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4"))
    if kafka:
        b = b.config("spark.jars.packages", KAFKA_PACKAGE)
    return b.getOrCreate()


def read_source(spark: SparkSession, source: str) -> DataFrame:
    if source.startswith("kafka://"):
        bootstrap, _, topic = source[len("kafka://"):].partition("/")
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", bootstrap)
               .option("subscribe", topic or "transactions")
               .option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", 50_000)
               .option("failOnDataLoss", "false")
               .load())
        return parse_kafka(raw)
    if source.startswith("files:"):
        return (spark.readStream.schema(TXN_SCHEMA)
                .option("maxFilesPerTrigger", 5)
                .option("mode", "PERMISSIVE")
                .json(source[len("files:"):]))
    raise ValueError(f"unsupported source {source!r}: use kafka://host:port/topic or files:<dir>")


def start(txns: DataFrame, out: str, fmt: str = "parquet", available_now: bool = False,
          cfg: RuleConfig = RuleConfig()) -> list[StreamingQuery]:
    """Start one append-mode query per output; each has its own checkpoint."""
    clean = deduplicate(validate(txns), cfg)
    outputs: dict[str, DataFrame] = {"bronze/transactions": clean,
                                     "marts/merchant_minute": merchant_minute_mart(clean, cfg)}
    for name, rule in RULES.items():
        outputs[f"alerts/{name}"] = rule(clean, cfg).select(*ALERT_COLUMNS)

    root = Path(out)
    queries = []
    for name, df in outputs.items():
        w = (df.writeStream.format(fmt).outputMode("append")
             .option("checkpointLocation", str(root / "_checkpoints" / name))
             .queryName(name.replace("/", "_")))
        w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime="10 seconds")
        queries.append(w.start(str(root / name)))
    return queries


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="txnstream.job")
    p.add_argument("--source", required=True)
    p.add_argument("--out", default="data/lake")
    p.add_argument("--format", default="parquet", choices=["parquet", "delta"])
    p.add_argument("--available-now", action="store_true", help="process what is there, then stop")
    a = p.parse_args(argv)
    spark = build_spark(kafka=a.source.startswith("kafka://"))
    queries = start(read_source(spark, a.source), a.out, a.format, a.available_now)
    for q in queries:
        q.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
