"""The forecast's features only use data that is at least 14 days old (no leakage)."""
import pandas as pd

import train_forecast as f


def toy_series(days=60):
    dates = pd.date_range("2026-08-01", periods=days)
    return pd.DataFrame({"event_date": dates, "genre": "drama", "daypart": "prime",
                         "avails": range(100, 100 + days)})


def test_lag_14_is_the_value_two_weeks_earlier():
    feats = f.add_features(toy_series())
    assert feats.loc[30, "lag_14"] == feats.loc[16, "avails"]


def test_features_do_not_see_the_last_13_days():
    base = f.add_features(toy_series())
    changed = toy_series()
    changed.loc[47:59, "avails"] = 999_999          # change the 13 days before day 59 (and day 59)
    feats = f.add_features(changed)
    for col in ["lag_14", "lag_21", "level_28"]:
        assert feats.loc[59, col] == base.loc[59, col]


def test_mape():
    assert f.mape([100, 200], [110, 180]) == 10.0