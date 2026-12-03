# ctv-ads-lakehouse

An ad-supported streaming (CTV, Connected TV) lakehouse on AWS: daily synthetic viewing and ad events land as Parquet, load incrementally into Apache Iceberg tables on S3, get modeled into a star schema with dbt on Athena, and feed a 14-day ad inventory forecast. Dagster orchestrates it all, one day per run.

All data is synthetic. Runs on the AWS Free plan with a $5 budget alert.

## The problem

A streaming service sells ad slots before they exist. If sales sells more drama prime-time slots than viewers will actually generate, campaigns under-deliver; if it sells fewer, slots go out empty and the money is lost.

This project answers:

1. **What did we sell and earn?** Avails, impressions, fill rate, revenue and eCPM by genre and daypart (star schema).
2. **Which ads drove purchases?** Last-touch attribution from conversion back to the ad seen before it.
3. **How many slots will we have?** Avails per genre and daypart, 14 days ahead (forecast).

## Results

Every number comes from a run of this repo.

| What | Result |
|---|---|
| Data | 2,000 viewers, 6 genres, 40 campaigns. First 120-day backfill: 127,052 sessions, 1,628,320 ad slots, 9,004 conversions; then 4 more days via a Dagster backfill (Aug 1 to Dec 2) |
| Lakehouse | 6 Iceberg tables on S3 (408 files, 15.9 MiB after the first load), registered in Glue, queried with Athena |
| Incremental, idempotent loads | Re-running the loader adds 0 rows; a forced reload of a day replaces it (row count = unique slot IDs) |
| dbt on Athena | 10 models (marts stored as Iceberg), 23 data quality tests, `PASS=33` |
| Business metrics (120 days) | Fill rate 72% on average, 82% prime time vs 53% mornings; eCPM $34.38 prime vs $28.47 mornings; $38,143 ad revenue; 96.9% of conversions attributed, median 302 min from ad to purchase |
| Forecast, test window Nov 15 to 28 | Per genre x daypart MAPE **23.6%** vs 28.9% for the baseline |
| Forecast, test window Nov 19 to Dec 2 | Per genre x daypart MAPE **22.4%** vs 27.9%; daily totals on normal days **2.8%** vs 5.0% |
| Thanksgiving | Both model and baseline under-forecast by about 20 to 25% (no holiday in the history) |
| Orchestration | Dagster backfill of 4 missing days, full pipeline per day, 4 min 32 s |
| Tests | 7 pytest tests, run by GitHub Actions on every push |

## Architecture

```mermaid
flowchart LR
    GEN[generate.py<br/>one day of events] -->|Parquet| LAND[data/landing/]
    LAND -->|load_to_iceberg.py<br/>incremental, idempotent| S3[(S3: Iceberg tables<br/>data + metadata)]
    S3 --- GLUE[Glue Data Catalog<br/>database ctv]
    GLUE --> DBT[dbt on Athena<br/>staging + star schema<br/>23 tests]
    DBT -->|Iceberg tables<br/>database ctv_marts| S3
    S3 -->|agg_daily_inventory| FC[train_forecast.py<br/>14-day forecast]
    FC --> MLF[MLflow<br/>params, scores, model]
    DAG[Dagster<br/>daily partitions] -.runs.-> GEN & LAND & DBT & FC
```

**The star schema** (database `ctv_marts`):

| Table | Grain | Notes |
|---|---|---|
| `fct_ad_slots` | one row per ad slot (avail) | filled = impression; revenue per slot |
| `fct_watch_sessions` | one row per viewing session | ad slots and impressions per session |
| `fct_conversions` | one row per purchase | last-touch attribution to the latest prior impression of that campaign |
| `agg_daily_inventory` | day x genre x daypart | avails, impressions, fill rate, revenue; feeds the forecast |
| `dim_viewer`, `dim_title`, `dim_campaign` | one row per entity | region and device; genre; advertiser, CPM, frequency cap |

## How to run

Needs an AWS account (Free plan is enough), the AWS CLI with a profile, and Python 3.12 via [uv](https://docs.astral.sh/uv/).

```bash
# 1. Environment
uv venv --python 3.12 && source .venv/bin/activate
uv pip install -r requirements.txt
cp .env.example .env            # then set your bucket name

# 2. AWS: one bucket and one Glue database (us-east-2 here)
aws s3 mb s3://<your-bucket> --region us-east-2 --profile ctv
aws glue create-database --database-input Name=ctv --region us-east-2 --profile ctv

# 3. Generate 120 days and load them into Iceberg
python generator/generate.py --start 2026-08-01 --end 2026-11-28
python loader/load_to_iceberg.py

# 4. Star schema and tests on Athena
set -a; source .env; set +a
cd dbt && dbt build --profiles-dir . && cd ..

# 5. Forecast (logs to MLflow; view with: mlflow ui --port 5000)
python forecast/train_forecast.py

# 6. Orchestration (UI at http://127.0.0.1:3000)
export DAGSTER_HOME=$PWD/.dagster
dagster dev -f orchestration/definitions.py

# Tests (no AWS needed)
python -m pytest -q
```

## Design decisions

| Decision | Why | Alternative considered |
|---|---|---|
| Iceberg on S3 instead of a warehouse | Cheap storage, open format, safe concurrent writes, snapshots and time travel, any engine can read it | Plain Parquet folders (no transactions or schema tracking), a warehouse like Snowflake (project 1) |
| Glue catalog + Athena | Serverless: no cluster to run, pay per query ($5 per TB scanned), native Iceberg support | Spark on EMR or Glue jobs (overkill at this size, costs money while running) |
| Partition by `event_date` | Daily loads touch one partition; queries for a date range read only those files | No partitioning (every query scans everything) |
| Incremental by partition metadata | The loader asks Iceberg which days exist, loads only missing days, and `--force` overwrites exactly one day | Watermark file or full reloads |
| One commit per backfill | One metadata update for 120 days instead of 120 | One commit per day (slow on S3, many small snapshots) |
| dbt tests instead of Great Expectations | Same tool as the models, runs in the same `dbt build`, includes business rules (frequency cap, reconciliation) | Great Expectations (another framework to run and maintain) |
| Last-touch attribution | Simple, explainable, standard starting point | Multi-touch or data-driven attribution |
| Forecast features at least 14 days old | The forecast horizon is 14 days, so anything newer would not exist at prediction time (tested) | Using yesterday's value (looks great offline, fails in production) |
| Seasonal-naive baseline | The rule a sales team would use: same weekday, last week | Comparing against nothing |
| Dagster with daily partitions | Each day can be run, re-run or backfilled on its own; asset graph shows lineage | Airflow (used in project 1), cron |
| Least-privilege IAM user | Code never uses the root login; the key only reaches S3, Glue and Athena | Root credentials (never) |

## Known limitations

- **Synthetic data.** Patterns (prime time, weekends, Thanksgiving) are built in, so the forecast learns a cleaner world than real CTV logs.
- **Holidays.** With only one Thanksgiving, in the test window, neither model nor baseline can learn it. Fix: a holiday calendar and at least a year of history.
- **Small series are noisy.** Some genre x daypart series have a few hundred slots a day, so percentage errors swing; daily totals are much more stable.
- **Schedule needs a running Dagster.** `dagster dev` on a laptop only fires the 6:07 am schedule while it runs. In production: Dagster on a server or Dagster Cloud.
- **Dimensions are replaced in full** each load (no history of changes). Fine for static synthetic dimensions; real ones would use SCD Type 2 (dbt snapshots).
- **No compaction.** Each load adds small files; at scale, run Iceberg compaction and snapshot expiry.
- **Broad managed IAM policies and one long-lived key.** In production: IAM Identity Center or roles, and policies scoped to one bucket and two databases.

## What changes at 100x

The shape stays; each part gets its distributed version.

| Today | At 100x |
|---|---|
| Python generator, daily files | Real event streams (Kafka or Kinesis) into S3 |
| pyiceberg loader on a laptop | Spark or Flink writing Iceberg, with scheduled compaction |
| Athena for dbt | Athena with provisioned capacity, or Trino/EMR for heavy models; incremental dbt models (merge on Iceberg) |
| Forecast on one machine | Per-series models in parallel, a feature store, MLflow model registry with staged promotion |
| Dagster dev on a laptop | Dagster Cloud or a server, alerts on failure and data freshness |
| One AWS account | Separate dev and prod accounts, infrastructure as code (Terraform), Lake Formation permissions |

## Repo layout

```
generator/generate.py          synthetic CTV events, one day at a time (seeded by date)
loader/load_to_iceberg.py      incremental, idempotent load into Iceberg (S3 + Glue)
dbt/                           staging views, star schema marts as Iceberg tables, 23 tests
forecast/train_forecast.py     14-day ad inventory forecast vs baseline, MLflow tracking
forecast/results/scores.json   scores from the latest run
orchestration/definitions.py   Dagster assets, daily partitions, schedule
tests/                         7 pytest tests (no AWS needed)
```

---

Built step by step with an AI tutor (Claude). Every number in this README comes from a run of this repo.
