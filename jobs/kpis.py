"""One long table of business KPIs, so dashboards and reports all read the same numbers."""
from pyspark.sql import functions as F

from jobs.common import read_table, save_table, spark_session, step


def main():
    spark = spark_session("kpis")
    with step(spark, "kpis") as counts:
        rows = []

        def add(source, name, value, unit):
            rows.append((source, name, float(round(value, 3)), unit))

        for audit in read_table(spark, "ops.row_audit").collect():
            source = audit["source"]
            totals = read_table(spark, f"silver.{source}").agg(
                F.count("*").alias("n"), F.sum("is_fraud").alias("fraud"),
                F.sum("amount_gbp").alias("value"),
                F.sum(F.col("amount_gbp") * F.col("is_fraud")).alias("fraud_value")).first()
            add(source, "payments", totals["n"], "count")
            add(source, "fraud payments", totals["fraud"], "count")
            add(source, "fraud rate", 100 * totals["fraud"] / totals["n"], "%")
            add(source, "payment value", totals["value"], "GBP")
            add(source, "fraud value", totals["fraud_value"], "GBP")
            add(source, "duplicates removed", audit["duplicates"], "count")
            add(source, "rows quarantined", audit["quarantined"], "count")

        for s in read_table(spark, "gold.decision_summary").collect():
            source = s["source"]
            add(source, "test PR-AUC", s["pr_auc"], "score")
            add(source, "test period: precision (blocked or reviewed)", s["precision_pct"], "%")
            add(source, "test period: recall (blocked or reviewed)", s["recall_pct"], "%")
            add(source, "test period: payments blocked", s["blocked"], "count")
            add(source, "test period: payments reviewed", s["reviewed"], "count")
            add(source, "test period: fraud value flagged", s["fraud_value_flagged_gbp"], "GBP")
            add(source, "test period: fraud value missed", s["fraud_value_missed_gbp"], "GBP")
            add(source, "test period: cost with model", s["cost_with_model_gbp"], "GBP")
            add(source, "test period: cost without model", s["cost_without_model_gbp"], "GBP")

        screen = read_table(spark, "gold.screening")
        add("screening", "payee names checked", screen.count(), "count")
        add("screening", "names matching the list", screen.filter("is_hit = 1").count(), "count")
        add("screening", "planted names placed", screen.filter("is_planted = 1").count(), "count")
        add("screening", "planted names found", screen.filter("is_hit = 1 and is_planted = 1").count(), "count")
        add("screening", "other names flagged", screen.filter("is_hit = 1 and is_planted = 0").count(), "count")

        save_table(spark.createDataFrame(rows, "source string, kpi string, value double, unit string"),
                   "gold.kpis")
        counts["rows_out"] = len(rows)


if __name__ == "__main__":
    main()
