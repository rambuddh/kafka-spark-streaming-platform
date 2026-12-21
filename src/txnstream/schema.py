from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

# JSON contract of a message on the `transactions` topic.
TXN_SCHEMA = StructType([
    StructField("txn_id", StringType(), False),
    StructField("card_id", StringType(), False),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("country", StringType()),
    StructField("channel", StringType()),       # pos | ecom | atm
    StructField("status", StringType()),        # APPROVED | DECLINED
    StructField("event_time", TimestampType()),
])

ALERT_COLUMNS = ["rule", "card_id", "window_start", "window_end", "txn_count", "total_amount", "detail"]
