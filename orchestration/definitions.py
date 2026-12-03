"""Step 5.1: the daily pipeline, orchestrated with Dagster.

    landing_files -> raw_tables -> dbt_marts -> inventory_forecast

Each asset is one step. Every run is for ONE day (a daily partition), so a
day can be run, re-run or backfilled on its own. If a step fails, the steps
after it do not run for that day.

The steps call the project's own scripts, so the pipeline runs exactly what
you can run by hand.

Usage:  dagster dev -f orchestration/definitions.py      (UI at http://127.0.0.1:3000)
"""
import subprocess
import sys
from pathlib import Path

from dagster import (AssetExecutionContext, DailyPartitionsDefinition, Definitions,
                     asset, build_schedule_from_partitioned_job, define_asset_job)

ROOT = Path(__file__).resolve().parent.parent          # project root
PYTHON = sys.executable                                # the venv's python
DBT = str(Path(sys.executable).parent / "dbt")         # the venv's dbt

daily = DailyPartitionsDefinition(start_date="2026-08-01")


def run(context: AssetExecutionContext, cmd: list, cwd: Path = ROOT) -> None:
    """Run one command; show its output in the Dagster logs; fail the step if it fails."""
    context.log.info("running: " + " ".join(cmd))
    result = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if result.stdout:
        context.log.info(result.stdout[-4000:])
    if result.returncode != 0:
        raise RuntimeError(f"command failed ({result.returncode}):\n{result.stderr[-4000:]}")


@asset(partitions_def=daily, group_name="ctv")
def landing_files(context: AssetExecutionContext) -> None:
    """Generate the day's events into data/landing/ (same date = same data)."""
    run(context, [PYTHON, "generator/generate.py", "--start", context.partition_key])


@asset(partitions_def=daily, deps=[landing_files], group_name="ctv")
def raw_tables(context: AssetExecutionContext) -> None:
    """Load the day into the Iceberg tables. --force replaces the day, so re-runs are safe."""
    run(context, [PYTHON, "loader/load_to_iceberg.py", "--date", context.partition_key, "--force"])


@asset(partitions_def=daily, deps=[raw_tables], group_name="ctv")
def dbt_marts(context: AssetExecutionContext) -> None:
    """Rebuild the star schema on Athena and run all data quality tests."""
    run(context, [DBT, "build", "--profiles-dir", "."], cwd=ROOT / "dbt")


@asset(partitions_def=daily, deps=[dbt_marts], group_name="ctv")
def inventory_forecast(context: AssetExecutionContext) -> None:
    """Retrain the inventory forecast on the newest data and log the run to MLflow."""
    run(context, [PYTHON, "forecast/train_forecast.py"])


daily_pipeline = define_asset_job("daily_pipeline", selection="*", partitions_def=daily)

defs = Definitions(
    assets=[landing_files, raw_tables, dbt_marts, inventory_forecast],
    jobs=[daily_pipeline],
    schedules=[build_schedule_from_partitioned_job(daily_pipeline, hour_of_day=6, minute_of_hour=7)],
)