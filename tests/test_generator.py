"""The generator is repeatable and obeys the ad-serving rules."""
from datetime import date

import pandas as pd

import generate as g

DAY = date(2026, 9, 15)


def test_same_date_gives_identical_data():
    dims = g.build_dimensions()
    first, second = g.generate_day(DAY, dims), g.generate_day(DAY, dims)
    for name in first:
        pd.testing.assert_frame_equal(first[name], second[name])


def test_frequency_cap_is_respected():
    slots = g.generate_day(DAY, g.build_dimensions())["ad_slots"]
    per_pair = slots[slots["filled"]].groupby(["viewer_id", "campaign_id"]).size()
    assert per_pair.max() <= g.FREQUENCY_CAP


def test_sold_slots_have_campaign_and_price_unsold_have_neither():
    slots = g.generate_day(DAY, g.build_dimensions())["ad_slots"]
    sold, unsold = slots[slots["filled"]], slots[~slots["filled"]]
    assert sold["campaign_id"].notna().all() and (sold["price_usd"] > 0).all()
    assert unsold["campaign_id"].isna().all() and unsold["price_usd"].isna().all()