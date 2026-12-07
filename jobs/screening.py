"""Checks every payee name against the OFAC sanctions list."""
from jobs.common import config, read_table, save_table, spark_session, step
from jobs.produce import read_sanctioned_names
from src.screening import best_match, build_index


def main():
    limit = config()["screening"]["match_score"]
    spark = spark_session("screening")
    with step(spark, "screening") as counts:
        payees = (read_table(spark, "silver.transfers")
                  .groupBy("payee_id", "payee_name").agg({"is_planted": "max"})
                  .toPandas())
        index = build_index(read_sanctioned_names())
        rows = []
        for payee in payees.itertuples():
            score, matched = best_match(payee.payee_name, index)
            rows.append((payee.payee_id, payee.payee_name, matched, float(round(score, 3)),
                         int(score >= limit), int(payee[3])))
        schema = ("payee_id string, payee_name string, closest_list_name string, score double, "
                  "is_hit int, is_planted int")
        save_table(spark.createDataFrame(rows, schema), "gold.screening")
        counts["rows_in"] = len(rows)
        counts["rows_out"] = sum(row[4] for row in rows)


if __name__ == "__main__":
    main()
