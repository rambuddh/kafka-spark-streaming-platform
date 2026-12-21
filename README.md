# Kafka + Spark Streaming Platform

A near-real-time card-transaction pipeline: **Kafka → Spark Structured Streaming**. It covers validation,
watermark-bounded deduplication, four stateful fraud rules, a bronze layer and a per-minute merchant data mart for
self-service dashboards.

> **Reference implementation.** This is a from-scratch, open-source rebuild of the streaming architecture I built as
> founding data engineer at a FinTech (credit lending and fraud detection). It contains no employer code or data.
> All transactions are synthetic, generated with labelled fraud scenarios.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>synthetic txns<br/>+ fraud scenarios] -->|key = card_id| K[(Kafka<br/>transactions)]
    K --> S[parse JSON] --> V[validate] --> D[dedupe within<br/>10 min watermark]
    D --> BR[(bronze/transactions)]
    D --> R1[velocity] --> AL[(alerts/*)]
    D --> R2[card testing] --> AL
    D --> R3[impossible travel] --> AL
    D --> R4[high amount] --> AL
    D --> M[merchant × minute] --> MT[(marts/merchant_minute)]
```

| Rule | Logic (defaults in `RuleConfig`) |
|---|---|
| `velocity` | ≥ 5 transactions on one card in a 5-minute window |
| `card_testing` | ≥ 3 e-commerce charges ≤ 2.00 in 10 minutes (stolen card being probed) |
| `impossible_travel` | Card-present use in ≥ 2 countries within 30 minutes |
| `high_amount` | ≥ 5,000, or ≥ 2,000 card-not-present (stateless) |

**Design choices**
- **One codebase for batch and streaming.** Every transformation in `pipeline.py` is a plain DataFrame function. Unit tests run them on small batches, and the job runs the same functions continuously.
- **Event time with a single watermark.** It is set once at deduplication. `dropDuplicatesWithinWatermark` keeps dedupe state bounded, and windowed rules emit in append mode, then expire their state.
- **One query per output**, each with its own checkpoint, so a slow rule never blocks the bronze layer, and outputs can be restarted or replayed independently.
- **Per-card ordering.** The producer keys messages by `card_id`, so a card's events stay in one partition.
- **Bad data is dropped early.** Malformed JSON, missing keys, non-positive amounts and unknown channels never reach the aggregates.

## Quickstart without Kafka (file source)

```bash
pip install -e ".[dev]"          # needs Java 8/11/17 for Spark
pytest -q                        # unit tests + an end-to-end streaming run

python -m txnstream.producer --out-dir data/incoming --n 3000
python -m txnstream.job --source files:data/incoming --out data/lake --available-now
```

## With Kafka

```bash
docker compose up -d             # Kafka (KRaft) + producer streaming 200 txns/s
pip install -e ".[kafka]"
python -m txnstream.job --source kafka://localhost:9092/transactions --out data/lake
```

On Databricks, use `--format delta` with a Unity Catalog volume path, or point the writers at UC tables.
Multiple streams can append to the same Delta table, so the alert outputs can be merged into one table there.

## Tests

- `test_producer.py`: the generator is deterministic, and normal traffic stays within every rule's bounds.
- `test_pipeline.py`: each injected scenario fires exactly its own rule and nothing else. It also covers dedupe counts, configurable thresholds, malformed Kafka payloads, and mart totals reconciling with clean data.
- `test_streaming_e2e.py`: runs the real job through a file stream across several micro-batches (`availableNow`) and checks bronze dedupe, alerts and the mart.

## Layout

```
src/txnstream/
  schema.py      message contract
  pipeline.py    parse, validate, dedupe, fraud rules, merchant mart
  job.py         sources (kafka:// | files:), one checkpointed query per output
  producer.py    synthetic generator with labelled fraud scenarios, Kafka or file output
docker-compose.yml
```

## License

MIT
