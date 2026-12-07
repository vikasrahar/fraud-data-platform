"""Data checks. If a serious check fails, the pipeline stops before KPIs are published."""
from pyspark.sql import functions as F

from jobs.common import append_table, config, read_table, save_table, spark_session, step, table_exists


def main():
    limit = config()["quality"]["max_quarantine_pct"]
    spark = spark_session("quality")
    with step(spark, "quality") as counts:
        checks = []

        def check(name, passed, detail):
            checks.append((name, int(bool(passed)), str(detail)))

        for row in read_table(spark, "ops.row_audit").collect():
            source = row["source"]
            silver = read_table(spark, f"silver.{source}")
            rows = silver.count()
            repeats = rows - silver.select("txn_id").distinct().count()
            check(f"{source}: table is not empty", rows > 0, rows)
            check(f"{source}: no repeated ids", repeats == 0, repeats)
            share = 100 * row["quarantined"] / row["received"]
            check(f"{source}: quarantine under {limit}%", share <= limit, f"{share:.3f}%")
            total = row["kept"] + row["quarantined"] + row["duplicates"]
            check(f"{source}: every message accounted for", total == row["received"], total)
            frauds = silver.agg(F.sum("is_fraud")).first()[0]
            check(f"{source}: has fraud examples", frauds and frauds > 0, frauds)

        if table_exists(spark, "ops.kafka_lag"):
            latest = read_table(spark, "ops.kafka_lag").orderBy(F.desc("measured_at")).first()["lag"]
            check("kafka: nothing left unread", latest == 0, latest)

        planted = read_table(spark, "gold.screening").filter("is_planted = 1")
        found = planted.filter("is_hit = 1").count()
        check("screening: finds at least 80% of planted names", found >= 0.8 * planted.count(),
              f"{found} of {planted.count()}")

        save_table(spark.createDataFrame(checks, "check_name string, passed int, detail string"),
                   "ops.quality_results")
        counts["rows_in"] = len(checks)
        counts["rows_out"] = sum(c[1] for c in checks)
        failed = [c for c in checks if not c[1]]
        for name, passed, detail in checks:
            print(f"  {'PASS' if passed else 'FAIL'}  {name} ({detail})")
        if failed:
            raise SystemExit(f"{len(failed)} data check(s) failed")


if __name__ == "__main__":
    main()
