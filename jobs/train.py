"""Trains models for each source and writes the scores, decisions and results to gold."""
import joblib
import pandas as pd

from jobs.common import DATA, config, read_table, save_table, spark_session, step, table_exists
from jobs.features import FEATURES
from src.modelling import train_and_decide


def main():
    settings = config()
    spark = spark_session("train")
    models_folder = DATA / "models"
    models_folder.mkdir(parents=True, exist_ok=True)
    with step(spark, "train") as counts:
        all_results, all_summaries = [], []
        for source, features in FEATURES.items():
            if not table_exists(spark, f"gold.features_{source}"):
                continue
            data = read_table(spark, f"gold.features_{source}").toPandas()
            print(f"Training on {source}: {len(data):,} payments", flush=True)
            results, summary, test, model = train_and_decide(data, features, settings)
            joblib.dump(model, models_folder / f"{source}.joblib")

            scored = test[["txn_id", "event_time", "amount_gbp", "is_fraud", "score", "action"]].copy()
            scored["event_time"] = scored["event_time"].astype(str)
            save_table(spark.createDataFrame(scored), f"gold.scored_{source}")
            all_results += [{"source": source, **row} for row in results]
            all_summaries += [{"source": source, **summary}]
            counts["rows_in"] += len(data)
            counts["rows_out"] += len(scored)
        save_table(spark.createDataFrame(pd.DataFrame(all_results)), "gold.model_results")
        save_table(spark.createDataFrame(pd.DataFrame(all_summaries)), "gold.decision_summary")


if __name__ == "__main__":
    main()
