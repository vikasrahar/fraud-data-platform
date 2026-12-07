# Fraud data platform

A small data platform that takes payments from several sources, streams them through Kafka,
cleans and models them with Spark, stores them as Apache Iceberg tables, and makes them
queryable with Trino. Airflow can schedule it. Everything runs on one computer in Docker.

This is a personal learning project, not a production system.

## Architecture

```mermaid
flowchart LR
    A[Card payments<br/>ULB, real] --> K[Kafka]
    B[Online payments<br/>IEEE-CIS, real, optional] --> K
    C[Bank transfers<br/>made up] --> K
    K --> BR[Bronze<br/>raw messages]
    BR --> SI[Silver<br/>clean, in pounds]
    FX[ECB exchange rates] --> SI
    SI --> GO[Gold<br/>features, scores, KPIs]
    SDN[OFAC sanctions list] --> SC[Name screening]
    SI --> SC --> GO
    GO --> TR[Trino] --> R[KPI report and SQL]
```

Spark does the processing. Tables are Iceberg files in S3-compatible storage (SeaweedFS),
with the table catalogue in Postgres, shared by Spark and Trino.

## Run it

You need Docker Desktop (give it at least 8 GB of memory in Settings, Resources) and Python 3.

```bash
python run.py --sample     # first: a quick check with small made-up data
python run.py --reset      # clear the sample data
python run.py              # the real run
python run.py --stop
```

The first run is slow because Docker downloads images and libraries.
Results are written to `reports/kpi_report.md`.

* **SQL:** `docker compose exec trino trino --catalog lake`, then try `sql/kpi_queries.sql`.
* **Airflow:** `python run.py --airflow`, then open http://localhost:8081.

`pipeline.yml` lists the steps and what each one needs. `run.py` and the Airflow DAG both read
it, so you add a step in one place. `config.yml` holds the settings.

## Add the Kaggle data (optional)

1. Sign in to Kaggle, open the *IEEE-CIS Fraud Detection* competition and accept its rules.
2. Download `train_transaction.csv` and `train_identity.csv`.
3. Put both in `data/raw/ieee/` and run `python run.py`.

Check the competition rules before using it, and never commit the files.

## Data

| Source | Real? | Used for | Terms |
|---|---|---|---|
| ULB / Worldline card payments ([Zenodo](https://zenodo.org/records/7395559)) | Yes, anonymised | Card fraud | ODbL 1.0 (database), DbCL 1.0 (contents) |
| IEEE-CIS Fraud Detection (Kaggle, from Vesta) | Yes, anonymised | Online payment fraud | Competition rules |
| ECB exchange rates | Yes | Converting to pounds | ECB reuse terms |
| OFAC SDN list | Yes | Name screening | US government publication |
| Bank transfers | **Made up** by `src/simulate.py` | Scam detection, screening test | This project |

The sources are not linked to each other: no customer appears in more than one.

## KPIs and checks

* **Business:** payments, fraud rate and value, precision, recall, blocked and reviewed counts,
  fraud value flagged and missed, cost with and without the model.
* **Screening:** names checked, hits, planted names found, other names flagged.
* **System:** time and row counts for each step (`ops.step_log`), duplicates and bad rows
  (`ops.row_audit`), unread Kafka messages (`ops.kafka_lag`).
* **Data checks:** the run stops before publishing KPIs if one fails (`ops.quality_results`).

## Models

For each source, logistic regression, random forest and gradient boosting are trained on the
first 60% of time, the winner is picked on the next 20%, and tested once on the last 20%.
Two score lines (review and block) are chosen on validation data to give the lowest assumed
cost, with a limit on how many cases reviewers can take.

## What has been tested

* Tested: unit tests, the full pipeline on sample data without Docker (`STORAGE=local`),
  running it twice, and the Airflow DAG with `airflow dags test`.
* Not yet tested: the Docker setup itself (Kafka, Iceberg, Trino, SeaweedFS, the Airflow
  service) and a run on the real downloads.

## Limitations

* One machine, one copy of everything, demo passwords. Not secure or highly available.
* Each run replays a fixed set of data; silver and gold are rebuilt in full.
* The datasets hide real dates, so start dates (and therefore exchange rates) are assumed.
* Made-up transfers are easier to detect than real scams.
* Name screening is simple: main names of individuals only, no aliases or dates of birth.
* Review and blocking costs are assumptions.
