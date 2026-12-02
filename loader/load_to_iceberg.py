"""Step 2.1: load the landing files into Iceberg tables (S3 + Glue catalog).

Incremental and idempotent:
  * only days that are in the landing folder but NOT yet in the table are loaded
    (Iceberg's own partition metadata says which days are already there)
  * --force reloads a day by overwriting exactly that day's partition, so
    loading the same day twice replaces it instead of duplicating it

Usage:
  python loader/load_to_iceberg.py              # load every day not loaded yet
  python loader/load_to_iceberg.py --date 2026-11-28 --force   # reload one day
"""
import argparse
import glob
import os
from datetime import date

import pandas as pd
import pyarrow as pa
from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import In

load_dotenv()   # AWS_PROFILE, AWS_REGION, BUCKET, GLUE_DATABASE from .env

LANDING = "data/landing"
DATABASE = os.environ.get("GLUE_DATABASE", "ctv")
FACTS = ["watch_sessions", "ad_slots", "conversions"]   # one partition per event_date
DIMS = ["viewers", "titles", "campaigns"]               # small, replaced in full


def get_catalog():
    """Glue on AWS. CATALOG_TYPE=sql gives a local catalog for tests (no AWS needed)."""
    if os.environ.get("CATALOG_TYPE") == "sql":
        os.makedirs("data/warehouse", exist_ok=True)
        return load_catalog("local", type="sql", uri="sqlite:///data/warehouse/catalog.db",
                            warehouse=f"file://{os.path.abspath('data/warehouse')}")
    region = os.environ["AWS_REGION"]
    return load_catalog("glue", type="glue", **{
        "glue.region": region, "s3.region": region,
        "warehouse": f"s3://{os.environ['BUCKET']}/warehouse"})


def to_arrow(df: pd.DataFrame) -> pa.Table:
    """Iceberg stores timestamps in microseconds; pandas uses nanoseconds."""
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            df[col] = df[col].astype("datetime64[us]")
    return pa.Table.from_pandas(df, preserve_index=False)


def get_or_create(catalog, name: str, data: pa.Table, partitioned: bool):
    identifier = f"{DATABASE}.{name}"
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        table = catalog.create_table(identifier, schema=data.schema)
        if partitioned:
            with table.update_spec() as spec:
                spec.add_identity("event_date")     # one folder of files per day
        print(f"created table {identifier}")
        return table


def loaded_days(table) -> set:
    """Days already in the table, read from Iceberg's own partition metadata."""
    if table.current_snapshot() is None:          # brand-new table, nothing loaded yet
        return set()
    parts = table.inspect.partitions().to_pylist()
    return {p["partition"]["event_date"] for p in parts}


def load_dims(catalog) -> None:
    for name in DIMS:
        data = to_arrow(pd.read_parquet(f"{LANDING}/dims/{name}.parquet"))
        table = get_or_create(catalog, name, data, partitioned=False)
        if table.current_snapshot() is None:
            table.append(data)                      # first load
        else:
            table.overwrite(data)                   # small tables: replace in full
        print(f"{name:<15} {data.num_rows:>7,} rows (replaced)")


def load_fact_days(table, name: str, days: list, replace: bool) -> int:
    """Load several days in ONE commit (fast on S3: one metadata update, not one per day)."""
    frames = [pd.read_parquet(f"{LANDING}/{name}/event_date={d}.parquet") for d in days]
    frames = [f for f in frames if len(f)]
    if not frames:
        return 0
    data = to_arrow(pd.concat(frames, ignore_index=True))
    if replace:
        # replace exactly these days: re-running a day can never create duplicates
        table.overwrite(data, overwrite_filter=In("event_date", [d.isoformat() for d in days]))
    else:
        table.append(data)                          # days not in the table yet
    return data.num_rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, help="load only this day")
    parser.add_argument("--force", action="store_true", help="reload even if already loaded")
    args = parser.parse_args()

    catalog = get_catalog()
    catalog.create_namespace_if_not_exists(DATABASE)
    load_dims(catalog)

    for name in FACTS:
        files = sorted(glob.glob(f"{LANDING}/{name}/event_date=*.parquet"))
        landing_days = [date.fromisoformat(f.split("=")[1][:10]) for f in files]
        sample = to_arrow(pd.read_parquet(files[0]))
        table = get_or_create(catalog, name, sample, partitioned=True)

        done = set() if args.force else loaded_days(table)
        todo = [d for d in landing_days if (args.date is None or d == args.date) and d not in done]
        rows = load_fact_days(table, name, todo, replace=args.force) if todo else 0
        if args.force:
            print(f"{name:<15} {len(todo):>3} days reloaded, {rows:>9,} rows (old rows replaced)")
        else:
            print(f"{name:<15} {len(todo):>3} new days, {rows:>9,} rows loaded "
                  f"({len(done)} days were already there)")


if __name__ == "__main__":
    main()