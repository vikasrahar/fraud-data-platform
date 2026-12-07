"""Gets the open data. Files already downloaded are not fetched again.

The IEEE-CIS data from Kaggle is optional because Kaggle needs you to sign in.
Put train_transaction.csv and train_identity.csv in data/raw/ieee to include it.
"""
import json
import shutil
import time
import urllib.request

import pandas as pd

from jobs.common import RAW, SAMPLE, config, spark_session, step
from src.simulate import make_sample_files

# Only the days the pipeline needs
FX_PERIODS = [("2013-08-20", "2013-09-30"), ("2017-11-20", "2018-07-31"), ("2025-12-20", "2026-03-31")]


def fetch(url, target, tries=5):
    """Downloads a file. Waits and tries again if the website is busy (for example a 503)."""
    if target.exists() and target.stat().st_size > 0:
        print(f"Already downloaded: {target.name}")
        return
    part = target.parent / (target.name + ".part")
    for attempt in range(1, tries + 1):
        print(f"Downloading {target.name} (try {attempt} of {tries}) ...", flush=True)
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "fraud-data-platform"})
            with urllib.request.urlopen(request, timeout=300) as response, open(part, "wb") as file:
                shutil.copyfileobj(response, file)
            part.rename(target)
            return
        except Exception as error:
            print(f"  failed: {error}", flush=True)
            if attempt == tries:
                raise
            time.sleep(15 * attempt)


def fetch_rates_from_ecb(settings):
    parts = []
    for start, end in FX_PERIODS:
        url = f"{settings['ecb_url']}&startPeriod={start}&endPeriod={end}"
        fetch(url, RAW / f"ecb_{start}.csv", tries=3)
        parts.append(pd.read_csv(RAW / f"ecb_{start}.csv"))
    return pd.concat(parts)[["CURRENCY", "TIME_PERIOD", "OBS_VALUE"]]


def rates_from_frankfurter_json(text):
    """Frankfurter republishes the same ECB reference rates. Turns its answer into our table."""
    rows = []
    for day, values in json.loads(text)["rates"].items():
        for currency, value in values.items():
            rows.append({"CURRENCY": currency, "TIME_PERIOD": day, "OBS_VALUE": value})
    return pd.DataFrame(rows)


def fetch_rates_from_frankfurter(settings):
    parts = []
    for start, end in FX_PERIODS:
        url = f"{settings['frankfurter_url']}/{start}..{end}?base=EUR&symbols=USD,GBP"
        target = RAW / f"frankfurter_{start}.json"
        fetch(url, target, tries=3)
        parts.append(rates_from_frankfurter_json(target.read_text()))
    return pd.concat(parts)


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
                try:
                    table = fetch_rates_from_ecb(settings)
                except Exception as error:
                    print(f"ECB website not working ({error}). Using Frankfurter, which republishes the same ECB rates.")
                    table = fetch_rates_from_frankfurter(settings)
                table.to_csv(rates, index=False)
        counts["rows_out"] = len(list(RAW.glob("*.csv")))
        if not (RAW / "ieee" / "train_transaction.csv").exists():
            print("IEEE-CIS files not found: that source will be skipped (see README).")


if __name__ == "__main__":
    main()
