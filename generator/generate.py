"""Step 1.5: synthetic data for a small ad-supported streaming (CTV) service.

Writes one day of events at a time, like a real daily feed landing in a folder:

  data/landing/dims/viewers.parquet, titles.parquet, campaigns.parquet
  data/landing/watch_sessions/event_date=YYYY-MM-DD.parquet
  data/landing/ad_slots/event_date=YYYY-MM-DD.parquet
  data/landing/conversions/event_date=YYYY-MM-DD.parquet

The same date always produces exactly the same data (seeded by the date),
so re-running a day is safe and repeatable.

Usage:
  python generator/generate.py --start 2026-08-01 --end 2026-11-28   # backfill
  python generator/generate.py --start 2026-11-29                     # one day
"""
import argparse
import math
import os
import random
from datetime import date, datetime, timedelta

import pandas as pd

OUT = "data/landing"
WINDOW_START = date(2026, 8, 1)

# ---------- the world ----------
N_VIEWERS = 2_000
GENRES = {"drama": 0.26, "reality": 0.22, "comedy": 0.20, "action": 0.14,
          "kids": 0.10, "documentary": 0.08}
REGIONS = {"Northeast": 0.2, "South": 0.35, "Midwest": 0.2, "West": 0.25}
DEVICES = {"Roku": 0.35, "Fire TV": 0.25, "Smart TV": 0.25, "Apple TV": 0.10, "Mobile": 0.05}

SESSIONS_PER_VIEWER_PER_DAY = 0.6
WEEKDAY_FACTOR = [0.92, 0.90, 0.92, 0.95, 1.08, 1.25, 1.20]   # Mon..Sun
HOLIDAY = {date(2026, 11, 25): 1.15, date(2026, 11, 26): 1.35,  # Thanksgiving week
           date(2026, 11, 27): 1.40, date(2026, 11, 28): 1.30}

# share of sessions starting in each hour (0..23): prime time dominates
HOUR_WEIGHTS = [2, 1, 1, 0.5, 0.5, 1, 2, 3, 3, 3, 3, 3,
                4, 4, 4, 5, 6, 8, 11, 14, 15, 13, 9, 5]


def daypart(hour: int) -> str:
    if 6 <= hour < 12:
        return "morning"
    if 12 <= hour < 17:
        return "afternoon"
    if 17 <= hour < 23:
        return "prime"
    return "late_night"


# chance an ad slot is sold, by daypart (advertisers want prime time)
DEMAND = {"morning": 0.55, "afternoon": 0.70, "prime": 0.90, "late_night": 0.60}
PRE_ROLL_SLOTS, MID_ROLL_SLOTS, MID_ROLL_EVERY_MIN = 3, 4, 15
FREQUENCY_CAP = 3                                  # same campaign, same viewer, per day

INDUSTRIES = {  # base CPM in USD, chance an exposed viewer converts, order value
    "retail":     (22, 0.010, 60),
    "auto":       (35, 0.002, 900),
    "food":       (18, 0.012, 25),
    "streaming":  (20, 0.008, 12),
    "finance":    (40, 0.003, 150),
    "travel":     (30, 0.004, 400),
}


def pick(rng, weights: dict):
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def build_dimensions() -> dict:
    rng = random.Random(42)
    viewers = []
    for i in range(1, N_VIEWERS + 1):
        # 70% already signed up before the window; the rest join over the 120 days (growth)
        signup = (WINDOW_START - timedelta(days=rng.randint(1, 400)) if rng.random() < 0.7
                  else WINDOW_START + timedelta(days=rng.randint(0, 119)))
        viewers.append({"viewer_id": i, "region": pick(rng, REGIONS),
                        "device": pick(rng, DEVICES), "signup_date": signup})

    titles = []
    for i in range(1, 121):
        genre = pick(rng, GENRES)
        titles.append({"title_id": i, "title": f"{genre.title()} #{i}", "genre": genre})

    advertisers = ["ShopMart", "Velo Motors", "Crunch Foods", "StreamPlus", "Northbank",
                   "SkyAway", "HomeNest", "Zest Cola", "Apex Auto", "CoinWise",
                   "TrailFit", "FreshBox"]
    industry_of = ["retail", "auto", "food", "streaming", "finance", "travel",
                   "retail", "food", "auto", "finance", "retail", "food"]
    campaigns = []
    for i in range(1, 41):
        a = rng.randrange(len(advertisers))
        industry = industry_of[a]
        start = WINDOW_START + timedelta(days=rng.randint(-40, 100))
        campaigns.append({
            "campaign_id": i, "advertiser": advertisers[a], "industry": industry,
            "base_cpm_usd": round(INDUSTRIES[industry][0] * rng.uniform(0.85, 1.15), 2),
            "target_genres": ",".join(sorted(rng.sample(list(GENRES), rng.randint(2, 4)))),
            "frequency_cap": FREQUENCY_CAP,
            "start_date": start, "end_date": start + timedelta(days=rng.randint(40, 90)),
        })
    return {"viewers": pd.DataFrame(viewers), "titles": pd.DataFrame(titles),
            "campaigns": pd.DataFrame(campaigns)}


def generate_day(day: date, dims: dict) -> dict:
    rng = random.Random(day.toordinal())          # same date -> same data, every run
    viewers = dims["viewers"][dims["viewers"]["signup_date"] <= day]
    titles_by_genre = dims["titles"].groupby("genre")["title_id"].apply(list).to_dict()
    camps = dims["campaigns"]
    active = camps[(camps["start_date"] <= day) & (camps["end_date"] >= day)]
    campaigns = active.to_dict("records")
    for c in campaigns:
        c["genres"] = set(c["target_genres"].split(","))

    expected = (len(viewers) * SESSIONS_PER_VIEWER_PER_DAY * WEEKDAY_FACTOR[day.weekday()]
                * HOLIDAY.get(day, 1.0))
    n_sessions = max(0, round(rng.gauss(expected, math.sqrt(expected))))
    viewer_ids = viewers["viewer_id"].tolist()

    sessions, slots, exposures = [], [], {}
    for n in range(1, n_sessions + 1):
        viewer = rng.choice(viewer_ids)
        hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
        started = datetime.combine(day, datetime.min.time()) + timedelta(
            hours=hour, minutes=rng.randint(0, 59), seconds=rng.randint(0, 59))
        part = daypart(hour)
        genre_weights = dict(GENRES)
        if part in ("morning", "afternoon"):
            genre_weights["kids"] *= 3                   # kids watch in the daytime
        genre = pick(rng, genre_weights)
        minutes = round(min(180, max(3, rng.lognormvariate(math.log(38), 0.6))), 1)
        session_id = f"{day:%Y%m%d}-{n:05d}"
        sessions.append({"session_id": session_id, "viewer_id": viewer,
                         "title_id": rng.choice(titles_by_genre[genre]), "genre": genre,
                         "started_at": started, "minutes_watched": minutes,
                         "event_date": day})

        # ad breaks: pre-roll at 0, then a mid-roll every 15 minutes actually watched
        breaks = [("pre", 0, PRE_ROLL_SLOTS)] + [
            ("mid", m, MID_ROLL_SLOTS) for m in range(MID_ROLL_EVERY_MIN, int(minutes), MID_ROLL_EVERY_MIN)]
        idx = 0
        for break_type, offset, n_slots in breaks:
            slot_time = started + timedelta(minutes=offset)
            for _ in range(n_slots):
                idx += 1
                campaign = None
                if rng.random() < DEMAND[part]:          # an advertiser wants this slot
                    eligible = [c for c in campaigns if genre in c["genres"]
                                and exposures.get((viewer, c["campaign_id"]), 0) < c["frequency_cap"]]
                    if eligible:
                        campaign = rng.choice(eligible)
                        exposures[(viewer, campaign["campaign_id"])] = \
                            exposures.get((viewer, campaign["campaign_id"]), 0) + 1
                price = None
                if campaign:
                    cpm = campaign["base_cpm_usd"] * (1.15 if break_type == "mid" else 1.0) \
                          * (1.2 if part == "prime" else 1.0)
                    price = round(cpm / 1000, 5)       # price of ONE impression
                slots.append({"slot_id": f"{session_id}-{idx:02d}", "session_id": session_id,
                              "viewer_id": viewer, "genre": genre, "daypart": part,
                              "break_type": break_type, "slot_time": slot_time,
                              "filled": campaign is not None,
                              "campaign_id": campaign["campaign_id"] if campaign else None,
                              "price_usd": price, "event_date": day})

    # conversions: each viewer-campaign pair seen today may lead to a purchase
    conversions, n = [], 0
    by_id = {c["campaign_id"]: c for c in campaigns}
    for (viewer, campaign_id), seen in sorted(exposures.items()):
        _, p, value = INDUSTRIES[by_id[campaign_id]["industry"]]
        if rng.random() < 1 - (1 - p) ** seen:
            n += 1
            conversions.append({
                "conversion_id": f"{day:%Y%m%d}-c{n:04d}", "viewer_id": viewer,
                "campaign_id": campaign_id,
                "converted_at": datetime.combine(day, datetime.min.time())
                                + timedelta(hours=rng.randint(18, 23), minutes=rng.randint(0, 59)),
                "order_value_usd": round(value * rng.uniform(0.5, 1.5), 2), "event_date": day})

    slots_df = pd.DataFrame(slots)
    slots_df["campaign_id"] = slots_df["campaign_id"].astype("Int64")
    return {"watch_sessions": pd.DataFrame(sessions), "ad_slots": slots_df,
            "conversions": pd.DataFrame(conversions, columns=[
                "conversion_id", "viewer_id", "campaign_id", "converted_at",
                "order_value_usd", "event_date"])}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat, help="default: same as --start")
    args = parser.parse_args()
    end = args.end or args.start

    dims = build_dimensions()
    os.makedirs(f"{OUT}/dims", exist_ok=True)
    for name, df in dims.items():
        df.to_parquet(f"{OUT}/dims/{name}.parquet", index=False)

    totals = {"watch_sessions": 0, "ad_slots": 0, "conversions": 0}
    day = args.start
    while day <= end:
        tables = generate_day(day, dims)
        for name, df in tables.items():
            os.makedirs(f"{OUT}/{name}", exist_ok=True)
            df.to_parquet(f"{OUT}/{name}/event_date={day}.parquet", index=False)
            totals[name] += len(df)
        s = tables["ad_slots"]
        print(f"{day}  sessions {len(tables['watch_sessions']):>5,}  ad slots {len(s):>6,}  "
              f"fill {s['filled'].mean():.0%}  conversions {len(tables['conversions']):>3}")
        day += timedelta(days=1)

    print(f"\ntotal: {totals['watch_sessions']:,} sessions | {totals['ad_slots']:,} ad slots | "
          f"{totals['conversions']:,} conversions")


if __name__ == "__main__":
    main()