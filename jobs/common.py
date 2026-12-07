"""Shared helpers: settings, Spark, saving tables and recording each step."""
import os
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
STORAGE = os.getenv("STORAGE", "iceberg")           # "local" is for tests without Docker
SAMPLE = os.getenv("SAMPLE", "0") == "1"             # small made-up data instead of downloads
DATA = Path(os.getenv("DATA_DIR", str(ROOT / "data")))
RAW = DATA / ("sample" if SAMPLE else "raw")
STATE = Path(os.getenv("STATE_DIR", str(DATA / "state")))
REPORTS = Path(os.getenv("REPORTS_DIR", str(ROOT / "reports")))
BUCKET = "lakehouse"
TOPICS = {"ulb": "card_ulb", "ieee": "card_ieee", "transfers": "bank_transfers"}

PACKAGES = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0",
    "org.apache.iceberg:iceberg-aws-bundle:1.11.0",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1",
    "org.postgresql:postgresql:42.7.7",
])


def config():
    with open(ROOT / "config.yml") as file:
        return yaml.safe_load(file)


def spark_session(name):
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.appName(name)
               .master("local[*]")
               .config("spark.driver.memory", os.getenv("SPARK_MEMORY", "2g"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.ui.enabled", "false"))
    if STORAGE == "iceberg":
        catalog = "spark.sql.catalog.lake"
        builder = (builder
                   .config("spark.jars.packages", PACKAGES)
                   .config("spark.jars.ivy", "/opt/ivy")
                   .config("spark.sql.extensions",
                           "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                   .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
                   .config(f"{catalog}.type", "jdbc")
                   .config(f"{catalog}.uri", "jdbc:postgresql://postgres:5432/iceberg")
                   .config(f"{catalog}.jdbc.user", "iceberg")
                   .config(f"{catalog}.jdbc.password", "iceberg")
                   .config(f"{catalog}.jdbc.schema-version", "V1")
                   .config(f"{catalog}.warehouse", f"s3://{BUCKET}/warehouse")
                   .config(f"{catalog}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                   .config(f"{catalog}.s3.endpoint", "http://s3:8333")
                   .config(f"{catalog}.s3.path-style-access", "true")
                   .config(f"{catalog}.client.region", "us-east-1"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _local_path(name):
    return str(DATA / "warehouse" / ("sample" if SAMPLE else "full") / name)


def table_exists(spark, name):
    if STORAGE == "iceberg":
        return spark.catalog.tableExists(f"lake.{name}")
    return Path(_local_path(name), "_SUCCESS").exists()


def read_table(spark, name):
    if STORAGE == "iceberg":
        return spark.table(f"lake.{name}")
    return spark.read.parquet(_local_path(name))


def save_table(df, name):
    """Replace the table with this data."""
    if STORAGE == "iceberg":
        df.writeTo(f"lake.{name}").using("iceberg").createOrReplace()
    else:
        df.write.mode("overwrite").parquet(_local_path(name))


def append_table(df, name):
    """Add rows to the table, creating it the first time."""
    if STORAGE == "local":
        df.write.mode("append").parquet(_local_path(name))
    elif table_exists(df.sparkSession, name):
        df.writeTo(f"lake.{name}").append()
    else:
        df.writeTo(f"lake.{name}").using("iceberg").create()


@contextmanager
def step(spark, name):
    """Time a step and record rows in, rows out and success or failure in ops.step_log."""
    counts = {"rows_in": 0, "rows_out": 0}
    started = time.time()
    status = "failed"
    try:
        yield counts
        status = "ok"
    finally:
        row = (name, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
               float(round(time.time() - started, 1)), int(counts["rows_in"]),
               int(counts["rows_out"]), status)
        schema = "step string, finished_at string, seconds double, rows_in long, rows_out long, status string"
        append_table(spark.createDataFrame([row], schema), "ops.step_log")
        print(f"[{name}] {status}: rows in {row[3]:,}, rows out {row[4]:,}, {row[2]}s", flush=True)
