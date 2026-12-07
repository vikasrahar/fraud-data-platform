"""Reads the results back (through Trino) and writes reports/kpi_report.md."""
import time

from jobs.common import REPORTS, SAMPLE, STORAGE, read_table, spark_session, step

QUERIES = {
    "Business KPIs": "SELECT source, kpi, value, unit FROM gold.kpis ORDER BY source, kpi",
    "Models": ("SELECT source, model, validation_pr_auc, test_pr_auc, chosen FROM gold.model_results "
               "ORDER BY source, validation_pr_auc DESC"),
    "Data checks": "SELECT check_name, passed, detail FROM ops.quality_results ORDER BY check_name",
    "System: pipeline steps": ("SELECT step, finished_at, seconds, rows_in, rows_out, status FROM ops.step_log "
                               "ORDER BY finished_at DESC, step LIMIT 20"),
}


def trino_query(sql):
    import trino
    connection = trino.dbapi.connect(host="trino", port=8080, user="report", catalog="lake")
    cursor = connection.cursor()
    for attempt in range(30):          # Trino can take a minute to start
        try:
            cursor.execute(sql)
            rows = cursor.fetchall()
            return [column[0] for column in cursor.description], rows
        except Exception as error:
            if attempt == 29:
                raise
            print(f"Waiting for Trino: {error}", flush=True)
            time.sleep(5)


def local_query(spark, sql):
    for table in ["gold.kpis", "gold.model_results", "ops.quality_results", "ops.step_log"]:
        name = table.replace(".", "_")
        read_table(spark, table).createOrReplaceTempView(name)
        sql = sql.replace(table, name)
    result = spark.sql(sql)
    return result.columns, [tuple(row) for row in result.collect()]


def show(value):
    if isinstance(value, float):
        return f"{value:,.3f}".rstrip("0").rstrip(".")
    return str(value)


def main():
    spark = spark_session("report")
    REPORTS.mkdir(parents=True, exist_ok=True)
    with step(spark, "report") as counts:
        lines = ["# KPI report", ""]
        if SAMPLE:
            lines += ["**SAMPLE RUN on made-up data. These are not real results.**", ""]
        lines += ["Queried with " + ("Trino." if STORAGE == "iceberg" else "Spark (test mode)."), ""]
        for title, sql in QUERIES.items():
            columns, rows = trino_query(sql) if STORAGE == "iceberg" else local_query(spark, sql)
            lines += [f"## {title}", "", "| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
            lines += ["| " + " | ".join(show(v) for v in row) + " |" for row in rows]
            lines += [""]
            counts["rows_out"] += len(rows)
        target = REPORTS / ("kpi_report_sample.md" if SAMPLE else "kpi_report.md")
        target.write_text("\n".join(lines))
        print(f"Report written: {target.name}")


if __name__ == "__main__":
    main()
