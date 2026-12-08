"""Step 4.1: forecast ad inventory (avails) 14 days ahead, per genre x daypart.

Question a sales team asks: "how many drama prime-time ad slots will we have
next Tuesday?" They sell campaigns before the slots exist.

  * input:  ctv_marts.agg_daily_inventory (built by dbt), read from Iceberg via Glue
  * test:   the last 14 days are held back; the model only sees days before them
  * score:  MAPE (mean absolute percentage error), lower is better
  * beat:   seasonal naive baseline = "same weekday, last observed week"
  * track:  every run is logged to MLflow (parameters, scores, the model)

Usage:  python forecast/train_forecast.py
"""
import json
import os
from datetime import timedelta

import joblib
import mlflow
import numpy as np
import pandas as pd
from dotenv import load_dotenv
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

load_dotenv()
HORIZON = 14                       # days ahead we forecast
CATEGORICAL = ["genre", "daypart", "day_of_week"]
NUMERIC = ["days_since_start", "lag_14", "lag_21", "level_28"]
HOLIDAYS = pd.to_datetime(["2026-11-25", "2026-11-26", "2026-11-27", "2026-11-28"])


def load_inventory() -> pd.DataFrame:
    """Daily avails per genre x daypart. FORECAST_SOURCE=local reads the landing files."""
    if os.environ.get("FORECAST_SOURCE") == "local":
        import duckdb
        df = duckdb.sql("""
            select event_date, genre, daypart, count(*) as avails
            from read_parquet('data/landing/ad_slots/*.parquet')
            group by all""").df()
    else:
        from pyiceberg.catalog import load_catalog
        region = os.environ["AWS_REGION"]
        catalog = load_catalog("glue", type="glue", **{"glue.region": region, "s3.region": region})
        df = catalog.load_table("ctv_marts.agg_daily_inventory").scan(
            selected_fields=("event_date", "genre", "daypart", "avails")).to_pandas()
    df["event_date"] = pd.to_datetime(df["event_date"])
    return df.sort_values(["genre", "daypart", "event_date"]).reset_index(drop=True)


def add_features(df: pd.DataFrame) -> pd.DataFrame:
    """Only information that is already known 14 days before the day being forecast."""
    df = df.copy()
    g = df.groupby(["genre", "daypart"])["avails"]
    df["lag_14"] = g.shift(14)                       # same series, 14 days earlier
    df["lag_21"] = g.shift(21)
    df["level_28"] = g.transform(lambda s: s.shift(14).rolling(28).mean())  # recent level
    df["day_of_week"] = df["event_date"].dt.day_name()
    df["days_since_start"] = (df["event_date"] - df["event_date"].min()).dt.days
    return df


def seasonal_naive(df: pd.DataFrame, cutoff) -> pd.Series:
    """Baseline: the value on the same weekday in the last week we have data for."""
    last_week = df[df["event_date"] > cutoff - timedelta(days=7)]
    last_week = last_week[last_week["event_date"] <= cutoff].assign(
        day_of_week=lambda d: d["event_date"].dt.day_name())
    lookup = last_week.set_index(["genre", "daypart", "day_of_week"])["avails"]
    test = df[df["event_date"] > cutoff]
    keys = list(zip(test["genre"], test["daypart"], test["event_date"].dt.day_name()))
    return pd.Series(lookup.reindex(keys).to_numpy(), index=test.index)


def mape(actual, predicted) -> float:
    actual, predicted = np.asarray(actual, float), np.asarray(predicted, float)
    return float(np.mean(np.abs(predicted - actual) / actual) * 100)


def main() -> None:
    df = add_features(load_inventory())
    cutoff = df["event_date"].max() - timedelta(days=HORIZON)     # last day the model may see
    train = df[(df["event_date"] <= cutoff)].dropna(subset=NUMERIC)
    test = df[df["event_date"] > cutoff]

    model = Pipeline([
        ("encode", ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL)],
                                     remainder="passthrough")),
        ("gbm", HistGradientBoostingRegressor(loss="poisson", max_iter=300,
                                              learning_rate=0.05, random_state=42)),
    ])

    mlflow.set_experiment("ctv-inventory-forecast")
    with mlflow.start_run():
        model.fit(train[CATEGORICAL + NUMERIC], train["avails"])
        test = test.assign(model=model.predict(test[CATEGORICAL + NUMERIC]),
                           baseline=seasonal_naive(df, cutoff))

        normal = ~test["event_date"].isin(HOLIDAYS)
        daily = test.groupby("event_date")[["avails", "model", "baseline"]].sum()
        normal_day = ~daily.index.isin(HOLIDAYS)
        scores = {
            "mape_model": mape(test["avails"], test["model"]),
            "mape_baseline": mape(test["avails"], test["baseline"]),
            "mape_model_normal_days": mape(test.loc[normal, "avails"], test.loc[normal, "model"]),
            "mape_baseline_normal_days": mape(test.loc[normal, "avails"], test.loc[normal, "baseline"]),
            "mape_model_holiday": mape(test.loc[~normal, "avails"], test.loc[~normal, "model"]),
            "mape_baseline_holiday": mape(test.loc[~normal, "avails"], test.loc[~normal, "baseline"]),
            # what the sales team plans with: total avails per day
            "daily_total_mape_model_normal_days": mape(daily.loc[normal_day, "avails"], daily.loc[normal_day, "model"]),
            "daily_total_mape_baseline_normal_days": mape(daily.loc[normal_day, "avails"], daily.loc[normal_day, "baseline"]),
            "daily_total_mape_model_holiday": mape(daily.loc[~normal_day, "avails"], daily.loc[~normal_day, "model"]),
            "daily_total_mape_baseline_holiday": mape(daily.loc[~normal_day, "avails"], daily.loc[~normal_day, "baseline"]),
        }
        mlflow.log_params({"horizon_days": HORIZON, "train_rows": len(train),
                           "test_rows": len(test), "cutoff": str(cutoff.date()),
                           "features": ",".join(CATEGORICAL + NUMERIC), "loss": "poisson"})
        mlflow.log_metrics(scores)
        os.makedirs("forecast/results", exist_ok=True)
        # the 14 test days, forecast vs actual, for the dashboard
        test[["event_date", "genre", "daypart", "avails", "model", "baseline"]].rename(
            columns={"model": "forecast", "baseline": "baseline_forecast"}).to_parquet(
            "forecast/results/forecast_vs_actual.parquet", index=False)
        joblib.dump(model, "forecast/results/inventory_model.joblib")
        mlflow.log_artifact("forecast/results/inventory_model.joblib")   # the model, kept with the run

    print(f"train: {train['event_date'].min().date()} to {cutoff.date()} ({len(train):,} rows)")
    print(f"test:  {test['event_date'].min().date()} to {test['event_date'].max().date()} "
          f"({len(test):,} rows, {HORIZON} days x 24 series)\n")
    print(f"{'MAPE, each genre x daypart':<30}{'model':>8}{'baseline':>10}")
    for label, key in [("all 14 test days", ""), ("normal days (10)", "_normal_days"),
                       ("Thanksgiving days (4)", "_holiday")]:
        print(f"{label:<30}{scores['mape_model' + key]:>7.1f}%{scores['mape_baseline' + key]:>9.1f}%")
    print(f"\n{'MAPE, total avails per day':<30}{'model':>8}{'baseline':>10}")
    for label, key in [("normal days (10)", "_normal_days"), ("Thanksgiving days (4)", "_holiday")]:
        print(f"{label:<30}{scores['daily_total_mape_model' + key]:>7.1f}%"
              f"{scores['daily_total_mape_baseline' + key]:>9.1f}%")

    print("\ntotal avails per test day:")
    print(daily.round().astype(int).to_string())

    with open("forecast/results/scores.json", "w") as f:
        json.dump({k: round(v, 2) for k, v in scores.items()}, f, indent=2)


if __name__ == "__main__":
    main()