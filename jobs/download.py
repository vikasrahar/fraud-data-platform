"""Gets the open data. Files already downloaded are not fetched again.

The IEEE-CIS data from Kaggle is optional because Kaggle needs you to sign in.
Put train_transaction.csv and train_identity.csv in data/raw/ieee to include it.
"""
import shutil
import urllib.request

import pandas as pd

from jobs.common import RAW, SAMPLE, config, spark_session, step
from src.simulate import make_sample_files

# Only the days the pipeline needs
FX_PERIODS = [("2013-08-20", "2013-09-30"), ("2017-11-20", "2018-07-31"), ("2025-12-20", "2026-03-31")]


def fetch(url, target):
    if target.exists() and target.stat().st_size > 0:
        print(f"Already downloaded: {target.name}")
        return
    print(f"Downloading {target.name} ...", flush=True)
    request = urllib.request.Request(url, headers={"User-Agent": "fraud-data-platform"})
    part = target.parent / (target.name + ".part")
    with urllib.request.urlopen(request, timeout=300) as response, open(part, "wb") as file:
        shutil.copyfileobj(response, file)
    part.rename(target)


def main():
    settings = config()["data"]
    RAW.mkdir(parents=True, exist_ok=True)
    spark = spark_session("download")
    with step(spark, "download") as counts:
        if SAMPLE:
            make_sample_files(RAW)
        else:
            fetch(settings["ulb_url"], RAW / "creditcard.csv")
            fetch(settings["sdn_url"], RAW / "sdn.csv")
            rates = RAW / "ecb_rates.csv"
            if not rates.exists():
                parts = []
                for start, end in FX_PERIODS:
                    url = f"{settings['ecb_url']}&startPeriod={start}&endPeriod={end}"
                    fetch(url, RAW / f"ecb_{start}.csv")
                    parts.append(pd.read_csv(RAW / f"ecb_{start}.csv"))
                pd.concat(parts)[["CURRENCY", "TIME_PERIOD", "OBS_VALUE"]].to_csv(rates, index=False)
        counts["rows_out"] = len(list(RAW.glob("*.csv")))
        if not (RAW / "ieee" / "train_transaction.csv").exists():
            print("IEEE-CIS files not found: that source will be skipped (see README).")


if __name__ == "__main__":
    main()
