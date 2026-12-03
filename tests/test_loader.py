"""The loader is incremental (skips loaded days) and idempotent (re-runs never duplicate).
Runs against a local Iceberg catalog in a temp folder: no AWS needed."""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def run(script, *args, cwd):
    env = {**os.environ, "CATALOG_TYPE": "sql"}
    out = subprocess.run([sys.executable, str(ROOT / script), *args], cwd=cwd, env=env,
                         capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return out.stdout


def ad_slot_rows(cwd):
    os.environ["CATALOG_TYPE"] = "sql"
    old = os.getcwd()
    os.chdir(cwd)
    try:
        import load_to_iceberg
        table = load_to_iceberg.get_catalog().load_table("ctv.ad_slots").scan().to_arrow()
        return table.num_rows, len(set(table.column("slot_id").to_pylist()))
    finally:
        os.chdir(old)


def test_incremental_and_idempotent(tmp_path):
    run("generator/generate.py", "--start", "2026-08-01", "--end", "2026-08-03", cwd=tmp_path)

    first = run("loader/load_to_iceberg.py", cwd=tmp_path)
    assert "3 new days" in first
    rows, unique = ad_slot_rows(tmp_path)
    assert rows == unique > 0

    second = run("loader/load_to_iceberg.py", cwd=tmp_path)          # nothing new to load
    assert "0 new days" in second
    assert ad_slot_rows(tmp_path) == (rows, unique)

    run("loader/load_to_iceberg.py", "--date", "2026-08-02", "--force", cwd=tmp_path)
    assert ad_slot_rows(tmp_path) == (rows, unique)                   # replaced, not doubled