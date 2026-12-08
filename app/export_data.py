"""Step 7.1: export the small reporting tables the app needs, from the lakehouse to Parquet.

The app reads these files with DuckDB, so it runs anywhere (laptop, Streamlit
Community Cloud) without AWS credentials, and costs nothing to host.
Re-run this after the pipeline to refresh the app's data.

Usage:  python app/export_data.py
Output: app/data/*.parquet
"""
import os
import shutil

from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog

load_dotenv()
TABLES = ["rpt_daily_kpis", "rpt_campaign_performance", "agg_daily_inventory"]
OUT = "app/data"


def main() -> None:
    region = os.environ["AWS_REGION"]
    catalog = load_catalog("glue", type="glue", **{"glue.region": region, "s3.region": region})
    os.makedirs(OUT, exist_ok=True)
    for name in TABLES:
        df = catalog.load_table(f"ctv_marts.{name}").scan().to_pandas()
        df.to_parquet(f"{OUT}/{name}.parquet", index=False)
        print(f"{name:<26} {len(df):>6,} rows")
    shutil.copy("forecast/results/forecast_vs_actual.parquet", f"{OUT}/forecast_vs_actual.parquet")
    print(f"{'forecast_vs_actual':<26} copied from forecast/results")


if __name__ == "__main__":
    main()