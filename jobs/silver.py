"""Cleans bronze data: one table per source, bad rows set aside, amounts converted to pounds."""
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

from jobs.common import RAW, TOPICS, config, read_table, save_table, spark_session, step

V = [f"V{i}" for i in range(1, 29)]
SCHEMAS = {
    "ulb": "txn_id string, Time double, " + ", ".join(f"{c} double" for c in V) + ", Amount double, Class int",
    "ieee": ("txn_id string, isFraud int, TransactionDT long, TransactionAmt double, ProductCD string, "
             "card1 long, card4 string, card6 string, P_emaildomain string, C1 double, C13 double, "
             "C14 double, D1 double, D15 double, DeviceType string"),
    "transfers": ("txn_id string, event_time string, sender_id string, payee_id string, payee_name string, "
                  "amount double, currency string, is_fraud int, is_planted int"),
}


def daily_rates(spark):
    """Pounds per euro and per dollar for every day. Weekends use the last working day."""
    table = pd.read_csv(RAW / "ecb_rates.csv", parse_dates=["TIME_PERIOD"])
    wide = table.pivot_table(index="TIME_PERIOD", columns="CURRENCY", values="OBS_VALUE").sort_index()
    days = pd.date_range(wide.index.min(), wide.index.max() + pd.Timedelta(days=7))
    wide = wide.reindex(days).ffill()
    rows = []
    for day, rate in wide.iterrows():
        rows.append((day.strftime("%Y-%m-%d"), "EUR", float(rate["GBP"])))
        rows.append((day.strftime("%Y-%m-%d"), "USD", float(rate["GBP"] / rate["USD"])))
        rows.append((day.strftime("%Y-%m-%d"), "GBP", 1.0))
    return spark.createDataFrame(rows, "rate_date string, currency string, to_gbp double")


def with_time(start_date, seconds_column):
    return F.timestamp_seconds(F.unix_timestamp(F.lit(start_date), "yyyy-MM-dd") + F.col(seconds_column))


def standardise(source, df, settings):
    """Give every source the same core columns: event_time, amount, currency, is_fraud."""
    if source == "ulb":
        return (df.withColumn("event_time", with_time(settings["ulb_start_date"], "Time"))
                  .withColumn("amount", F.col("Amount")).withColumn("currency", F.lit("EUR"))
                  .withColumn("is_fraud", F.col("Class")).drop("Class"))
    if source == "ieee":
        return (df.withColumn("event_time", with_time(settings["ieee_start_date"], "TransactionDT"))
                  .withColumn("amount", F.col("TransactionAmt")).withColumn("currency", F.lit("USD"))
                  .withColumn("is_fraud", F.col("isFraud")).drop("isFraud", "TransactionAmt"))
    return df.withColumn("event_time", F.to_timestamp("event_time"))


def main():
    settings = config()["data"]
    spark = spark_session("silver")
    with step(spark, "silver") as counts:
        bronze = read_table(spark, "bronze.events")
        rates = daily_rates(spark)
        audit = []
        for source, topic in TOPICS.items():
            raw = bronze.filter(F.col("topic") == topic)
            received = raw.count()
            if received == 0:
                continue
            parsed = raw.select(F.from_json("payload", SCHEMAS[source]).alias("r")).select("r.*")

            # Remove messages delivered twice, then identical rows in the card file
            unique = parsed.dropDuplicates(["txn_id"])
            if source == "ulb":
                # Keep the first copy of identical payments, so reruns give the same result
                same = Window.partitionBy("Time", *V, "Amount", "Class").orderBy("txn_id")
                unique = unique.withColumn("n", F.row_number().over(same)).filter("n = 1").drop("n")

            table = standardise(source, unique, settings).withColumn("source", F.lit(source))
            table = (table.withColumn("rate_date", F.date_format("event_time", "yyyy-MM-dd"))
                          .join(F.broadcast(rates), ["rate_date", "currency"], "left")
                          .withColumn("amount_gbp", F.round(F.col("amount") * F.col("to_gbp"), 2)))
            reason = (F.when(F.col("txn_id").isNull() | F.col("event_time").isNull(), "missing id or time")
                       .when(F.col("amount").isNull() | (F.col("amount") < 0), "bad amount")
                       .when(F.col("is_fraud").isNull() | ~F.col("is_fraud").isin(0, 1), "bad label")
                       .when(F.col("amount_gbp").isNull(), "no exchange rate"))
            table = table.withColumn("reject_reason", reason).cache()

            good = table.filter(F.col("reject_reason").isNull()).drop("reject_reason")
            bad = table.filter(F.col("reject_reason").isNotNull())
            save_table(good, f"silver.{source}")
            save_table(bad, f"silver.{source}_quarantine")

            kept, rejected = good.count(), bad.count()
            different_ids = parsed.select("txn_id").distinct().count()
            audit.append((source, received, kept, rejected, received - kept - rejected,
                          received - different_ids))
            counts["rows_in"] += received
            counts["rows_out"] += kept
            table.unpersist()

        schema = ("source string, received long, kept long, quarantined long, "
                  "duplicates long, redelivered long")
        save_table(spark.createDataFrame(audit, schema), "ops.row_audit")


if __name__ == "__main__":
    main()
