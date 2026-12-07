"""Builds the clues the models use. Only the current and earlier payments are looked at."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from jobs.common import read_table, save_table, spark_session, step, table_exists

DAY = 24 * 3600
BASE = ["txn_id", "event_time", "amount_gbp", "is_fraud"]
FEATURES = {
    "ulb": ["amount_gbp", "hour"] + [f"V{i}" for i in range(1, 29)],
    "ieee": ["amount_gbp", "hour", "card_count_24h", "amount_vs_card_usual", "is_credit",
             "is_mobile", "free_email", "product_code", "C1", "C13", "C14", "D1", "D15"],
    "transfers": ["amount_gbp", "hour", "amount_vs_usual", "is_new_payee", "payee_age_days",
                  "payee_senders_7d", "payee_received_7d", "sender_count_24h"],
}


def last(column, seconds):
    return (Window.partitionBy(column).orderBy(F.col("event_time").cast("long"))
            .rangeBetween(-seconds, 0))


def earlier(column):
    return Window.partitionBy(column).orderBy("event_time", "txn_id").rowsBetween(Window.unboundedPreceding, -1)


def ieee_features(df):
    usual = F.avg("amount_gbp").over(earlier("card1"))
    return (df.withColumn("card_count_24h", F.count("*").over(last("card1", DAY)))
              .withColumn("amount_vs_card_usual", F.coalesce(F.col("amount_gbp") / usual, F.lit(1.0)))
              .withColumn("is_credit", (F.col("card6") == "credit").cast("int"))
              .withColumn("is_mobile", (F.col("DeviceType") == "mobile").cast("int"))
              .withColumn("free_email", F.col("P_emaildomain")
                          .isin("gmail.com", "yahoo.com", "hotmail.com", "outlook.com").cast("int"))
              .withColumn("product_code", F.instr(F.lit("WHCSR"), F.col("ProductCD"))))


def transfer_features(df):
    usual = F.avg("amount_gbp").over(earlier("sender_id"))
    pair = Window.partitionBy("sender_id", "payee_id").orderBy("event_time", "txn_id")
    first_seen = F.min(F.col("event_time").cast("long")).over(Window.partitionBy("payee_id"))
    week = last("payee_id", 7 * DAY)
    return (df.withColumn("amount_vs_usual", F.coalesce(F.col("amount_gbp") / usual, F.lit(1.0)))
              .withColumn("is_new_payee", (F.row_number().over(pair) == 1).cast("int"))
              .withColumn("payee_age_days", (F.col("event_time").cast("long") - first_seen) / DAY)
              .withColumn("payee_senders_7d", F.size(F.collect_set("sender_id").over(week)))
              .withColumn("payee_received_7d", F.sum("amount_gbp").over(week))
              .withColumn("sender_count_24h", F.count("*").over(last("sender_id", DAY))))


def main():
    spark = spark_session("features")
    with step(spark, "features") as counts:
        for source, features in FEATURES.items():
            if not table_exists(spark, f"silver.{source}"):
                continue
            df = read_table(spark, f"silver.{source}").withColumn("hour", F.hour("event_time"))
            if source == "ieee":
                df = ieee_features(df)
            if source == "transfers":
                df = transfer_features(df)
            columns = BASE + [c for c in features if c not in BASE]
            save_table(df.select(columns), f"gold.features_{source}")
            rows = read_table(spark, f"gold.features_{source}").count()
            counts["rows_in"] += rows
            counts["rows_out"] += rows


if __name__ == "__main__":
    main()
