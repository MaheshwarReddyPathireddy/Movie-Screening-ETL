"""Pandas reference implementation of the ETL rules in src/transforms.py.

Two jobs:  (1) lets the whole project run with no Spark/AWS (load into SQLite, run the analytics SQL);
           (2) is the 'oracle' that tests/test_parity.py compares the PySpark output against.
"""
import os
import sqlite3
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from schema import (AGG_COLS, DIM_MOVIE_COLS, DIM_THEATER_COLS, FACT_COLS, RAW_SCREENING_COLS,  # noqa: E402
                    REJECT_COLS)


def read_csv_str(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])


def read_raw(raw_dir, start=None, end=None):
    frames = []
    base = os.path.join(raw_dir, "screenings")
    for d in sorted(os.listdir(base)):
        dt = d.split("=", 1)[1]
        if (start and dt < start) or (end and dt > end):
            continue
        frames.append(read_csv_str(os.path.join(base, d, "screenings.csv")))
    return pd.concat(frames, ignore_index=True), read_csv_str(os.path.join(raw_dir, "movies.csv")), \
        read_csv_str(os.path.join(raw_dir, "theaters.csv"))


def _strip(df):
    return df.apply(lambda c: c.str.strip() if pd.api.types.is_string_dtype(c) else c)


def run_reference(raw_screenings, raw_movies, raw_theaters):
    movies = _strip(raw_movies.copy())
    movies["genre"] = movies["genre"].str.lower().str.title()       # == Spark initcap
    movies["rating"] = movies["rating"].str.upper()
    movies["runtime_min"] = pd.to_numeric(movies["runtime_min"], errors="coerce").astype("Int64")
    movies["release_date"] = pd.to_datetime(movies["release_date"], errors="coerce").dt.date
    movies = movies.drop_duplicates("movie_id")[DIM_MOVIE_COLS]

    theaters = _strip(raw_theaters.copy())
    theaters["city"] = theaters["city"].str.lower().str.title()
    theaters["state"] = theaters["state"].str.upper()
    theaters["screens"] = pd.to_numeric(theaters["screens"], errors="coerce").astype("Int64")
    theaters = theaters.drop_duplicates("theater_id")[DIM_THEATER_COLS]

    s = _strip(raw_screenings[RAW_SCREENING_COLS].copy())
    s["show_ts"] = pd.to_datetime(s["show_datetime"], format="%Y-%m-%d %H:%M", errors="coerce") \
        .fillna(pd.to_datetime(s["show_datetime"], format="%d/%m/%Y %H:%M", errors="coerce"))
    s["format"] = s["format"].str.upper()
    for c in ("screen_no", "capacity", "tickets_sold"):
        s[c] = pd.to_numeric(s[c], errors="coerce")
    s["ticket_price"] = pd.to_numeric(s["ticket_price"], errors="coerce")
    s["concessions_revenue"] = pd.to_numeric(s["concessions_revenue"], errors="coerce").fillna(0.0)
    s["extract_ts"] = pd.to_datetime(s["extract_ts"], errors="coerce")

    s = s.sort_values("extract_ts", ascending=False, na_position="last", kind="stable") \
         .drop_duplicates("screening_id", keep="first").reset_index(drop=True)
    n_dedup = len(s)

    s["fallback_price"] = s.groupby(["theater_id", "format"])["ticket_price"].transform("mean").round(2)
    s = s.merge(movies[["movie_id", "title", "release_date"]].rename(columns={"title": "_title"}), on="movie_id", how="left") \
         .merge(theaters[["theater_id", "theater_name"]].rename(columns={"theater_name": "_tname"}), on="theater_id", how="left")

    conds = [
        s["screening_id"].isna() | (s["screening_id"] == ""),
        s["show_ts"].isna(),
        s["capacity"].isna() | (s["capacity"] <= 0),
        s["tickets_sold"].isna() | (s["tickets_sold"] < 0),
        s["_title"].isna(),
        s["_tname"].isna(),
        s["ticket_price"].isna() & s["fallback_price"].isna(),
        s["ticket_price"] <= 0,
    ]
    reasons = ["missing_screening_id", "invalid_show_datetime", "invalid_capacity", "invalid_tickets_sold",
               "unknown_movie", "unknown_theater", "missing_price", "invalid_price"]
    s["reject_reason"] = np.select(conds, reasons, default="")
    rejects = s[s["reject_reason"] != ""][REJECT_COLS].reset_index(drop=True)
    v = s[s["reject_reason"] == ""].copy()

    price = v["ticket_price"].fillna(v["fallback_price"])
    tickets = np.minimum(v["tickets_sold"], v["capacity"])
    v["price_imputed"] = v["ticket_price"].isna()
    v["oversold_capped"] = v["tickets_sold"] > v["capacity"]
    v["show_date"] = v["show_ts"].dt.date
    v["year_month"] = v["show_ts"].dt.strftime("%Y-%m")
    v["show_hour"] = v["show_ts"].dt.hour
    v["day_of_week"] = v["show_ts"].dt.dayofweek + 1
    v["is_weekend"] = v["day_of_week"] >= 6
    v["daypart"] = np.where(v["show_hour"] < 17, "Matinee", np.where(v["show_hour"] < 21, "Evening", "Late Night"))
    v["ticket_revenue"] = (tickets * price).round(2)
    v["occupancy_pct"] = (tickets * 100.0 / v["capacity"]).round(2)
    v["days_since_release"] = (pd.to_datetime(v["show_date"]) - pd.to_datetime(v["release_date"])).dt.days
    v["ticket_price"], v["tickets_sold"] = price.round(2), tickets
    v["total_revenue"] = (v["ticket_revenue"] + v["concessions_revenue"]).round(2)
    for c in ("screen_no", "capacity", "tickets_sold", "show_hour", "day_of_week", "days_since_release"):
        v[c] = v[c].astype(int)
    fact = v[FACT_COLS].sort_values("screening_id").reset_index(drop=True)

    agg = (fact.groupby(["show_date", "movie_id"]).agg(
        screenings=("screening_id", "count"), theaters=("theater_id", "nunique"),
        tickets_sold=("tickets_sold", "sum"), total_revenue=("total_revenue", "sum"),
        avg_occupancy_pct=("occupancy_pct", "mean")).reset_index())
    agg["total_revenue"], agg["avg_occupancy_pct"] = agg["total_revenue"].round(2), agg["avg_occupancy_pct"].round(2)
    agg = agg[AGG_COLS]

    report = {"deduped_rows": n_dedup, "valid_rows": len(fact), "rejected_rows": len(rejects),
              "rejected_by_reason": rejects["reject_reason"].value_counts().to_dict(),
              "prices_imputed": int(fact["price_imputed"].sum()), "oversold_capped": int(fact["oversold_capped"].sum())}
    return {"dim_movie": movies, "dim_theater": theaters, "fact_screenings": fact, "agg_daily_movie": agg,
            "rejects": rejects, "report": report}


def load_sqlite(out, path=":memory:"):
    if path != ":memory:" and os.path.exists(path):
        os.remove(path)
    con = sqlite3.connect(path)
    for t in ("dim_movie", "dim_theater", "fact_screenings", "agg_daily_movie"):
        df = out[t].copy()
        for c in df.columns:
            if df[c].dtype == "bool":
                df[c] = df[c].astype(int)
        df.to_sql(t, con, index=False)
    con.execute("CREATE INDEX ix_fact_date ON fact_screenings(show_date)")
    return con
