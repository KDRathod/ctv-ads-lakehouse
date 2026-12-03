"""Lets the tests import the project's scripts (plain folders, not a package)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for folder in ["generator", "loader", "forecast"]:
    sys.path.insert(0, str(ROOT / folder))