import json
import os
import sys

import pytest

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("txnstream-tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="session")
def rows():
    from txnstream.producer import generate
    return generate(n_normal=1500, seed=11)


@pytest.fixture(scope="session")
def txns(spark, rows):
    """Generated records parsed exactly as the file source parses them."""
    from txnstream.schema import TXN_SCHEMA
    return spark.read.schema(TXN_SCHEMA).json(spark.sparkContext.parallelize([json.dumps(r) for r in rows]))
