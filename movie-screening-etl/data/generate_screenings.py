"""Generate raw movie-screening data the way a theatre-chain source system would drop it:

  raw/movies.csv
  raw/theaters.csv
  raw/screenings/dt=YYYY-MM-DD/screenings.csv      <- one Hive-style folder per business day

The data is deliberately DIRTY (duplicate re-deliveries, mixed date formats, nulls, oversold shows,
negative counts, unknown movie ids, messy casing) so the ETL's cleaning + quarantine logic has real work to do.

    python data/generate_screenings.py --out data/raw --start 2025-01-01 --days 59 --seed 7
"""
import argparse
import csv
import math
import os
import random
from datetime import date, datetime, timedelta

THEATERS = [  # id, name, city, state, screens
    ("T01", "Harbor Cinemas", "Seattle", "WA", 8), ("T02", "Pioneer Square 12", "Portland", "OR", 6),
    ("T03", "Bayview Multiplex", "San Jose", "CA", 10), ("T04", "Sunset Grand", "Los Angeles", "CA", 12),
    ("T05", "Liberty Theatres", "New York", "NY", 9), ("T06", "Beacon Hill Screens", "Boston", "MA", 6),
    ("T07", "Lakeshore IMAX", "Chicago", "IL", 8), ("T08", "Lone Star Cinemas", "Dallas", "TX", 10),
]
# id, title (fictional), genre, rating, runtime, release_date, distributor, hype(0.5-2.0)
MOVIES = [
    ("M01", "Echoes of Orion", "Sci-Fi", "PG-13", 142, "2024-11-22", "Northlight", 1.9),
    ("M02", "The Last Lighthouse", "Drama", "PG-13", 118, "2024-12-06", "Meridian", 1.0),
    ("M03", "Crimson Harvest", "Horror", "R", 101, "2024-12-20", "Blackbird", 1.2),
    ("M04", "Pocket Dragons", "Animation", "PG", 96, "2024-12-25", "Brightpixel", 1.8),
    ("M05", "Midnight at Marlowe's", "Thriller", "R", 124, "2025-01-03", "Meridian", 1.1),
    ("M06", "Sunny Side Up", "Comedy", "PG-13", 104, "2025-01-03", "Northlight", 1.0),
    ("M07", "Iron Meridian", "Action", "PG-13", 131, "2025-01-10", "Titanreel", 1.7),
    ("M08", "Paper Moons", "Romance", "PG", 109, "2025-01-10", "Brightpixel", 0.8),
    ("M09", "Ghost Protocol Zero", "Action", "R", 127, "2025-01-17", "Titanreel", 1.4),
    ("M10", "Wanderers of the Reef", "Documentary", "G", 88, "2025-01-17", "Meridian", 0.5),
    ("M11", "Kitchen Wars", "Comedy", "R", 98, "2025-01-24", "Blackbird", 0.9),
    ("M12", "Starlight Express", "Animation", "G", 92, "2025-01-24", "Brightpixel", 1.3),
    ("M13", "Dust & Thunder", "Western", "R", 138, "2025-01-31", "Titanreel", 0.8),
    ("M14", "The Cartographer", "Mystery", "PG-13", 115, "2025-01-31", "Meridian", 1.0),
    ("M15", "Neon Requiem", "Sci-Fi", "R", 133, "2025-02-07", "Northlight", 1.5),
    ("M16", "Grandma's Heist", "Comedy", "PG-13", 106, "2025-02-07", "Blackbird", 1.1),
    ("M17", "Tides of Ember", "Fantasy", "PG-13", 149, "2025-02-14", "Titanreel", 1.9),
    ("M18", "Love in Transit", "Romance", "PG-13", 102, "2025-02-14", "Brightpixel", 1.2),
    ("M19", "Subterranean", "Horror", "R", 97, "2025-02-21", "Blackbird", 1.0),
    ("M20", "Tiny Titans", "Animation", "PG", 94, "2025-02-21", "Brightpixel", 1.4),
]
SHOW_HOURS = [11, 13, 15, 17, 19, 20, 22]
FORMATS = [("2D", 12.0, 0.70), ("3D", 16.0, 0.12), ("IMAX", 20.0, 0.18)]


def build(out, start, days, seed):
    rnd = random.Random(seed)
    os.makedirs(out, exist_ok=True)

    # ---- dimensions (a little dirty on purpose) ----
    with open(f"{out}/theaters.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["theater_id", "theater_name", "city", "state", "screens"])
        for i, (tid, name, city, st, sc) in enumerate(THEATERS):
            w.writerow([tid, f" {name} ", city.upper() if i % 3 == 0 else city.lower() if i % 3 == 1 else city, st.lower() if i % 4 == 0 else st, sc])
    with open(f"{out}/movies.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["movie_id", "title", "genre", "rating", "runtime_min", "release_date", "distributor"])
        for i, (mid, t, g, r, rt, rel, d, _) in enumerate(MOVIES):
            w.writerow([mid, t, f" {g.lower()} " if i % 5 == 0 else g.upper() if i % 7 == 0 else g, r, rt, rel, d])

    screens = {}                                   # (theater, screen_no) -> (capacity, premium?)
    for tid, _, _, _, n in THEATERS:
        for s in range(1, n + 1):
            screens[(tid, s)] = (rnd.choice([80, 110, 140, 180, 240]), tid == "T07" and s <= 2)

    n_rows = 0
    for k in range(days):
        day = date.fromisoformat(start) + timedelta(days=k)
        weekend = day.weekday() >= 4               # Fri-Sun
        rows = []
        for (tid, sno), (cap, premium) in screens.items():
            for hour in rnd.sample(SHOW_HOURS, rnd.randint(4, 6)):
                active = [m for m in MOVIES if date.fromisoformat(m[5]) <= day]
                # popularity decays ~exponentially after release (a movie's 'legs')
                weights = [m[7] * math.exp(-(day - date.fromisoformat(m[5])).days / 28) + 0.05 for m in active]
                m = rnd.choices(active, weights)[0]
                age = (day - date.fromisoformat(m[5])).days
                fmt, base_price, _ = rnd.choices(FORMATS, [f[2] for f in FORMATS])[0] if not premium else FORMATS[2]
                demand = m[7] * math.exp(-age / 35) * (1.35 if weekend else 0.85) * (1.25 if 17 <= hour <= 21 else 0.8)
                occ = max(0.02, min(1.0, rnd.gauss(0.18 + 0.30 * demand, 0.10)))
                price = round(base_price * (1.2 if weekend else 1.0) * (0.8 if hour < 15 else 1.0), 2)
                sold = int(cap * occ)
                dt = datetime(day.year, day.month, day.day, hour, rnd.choice([0, 15, 30, 45]))
                rows.append({
                    "screening_id": f"{tid}-{sno:02d}-{dt:%Y%m%d%H%M}", "theater_id": tid, "screen_no": sno,
                    "movie_id": m[0], "show_datetime": dt.strftime("%Y-%m-%d %H:%M"), "format": fmt,
                    "capacity": cap, "tickets_sold": sold, "ticket_price": price,
                    "concessions_revenue": round(sold * rnd.uniform(3.5, 8.0), 2),
                    "extract_ts": (datetime.combine(day, datetime.min.time()) + timedelta(days=1, hours=2)).isoformat(sep=" "),
                })

        # ---------------- inject realistic data-quality problems ----------------
        for r in rnd.sample(rows, max(1, len(rows) // 100)):          # late correction re-delivered later
            dup = dict(r)
            dup["tickets_sold"] = min(int(r["capacity"]), int(r["tickets_sold"]) + rnd.randint(1, 6))
            dup["extract_ts"] = (datetime.fromisoformat(r["extract_ts"]) + timedelta(hours=5)).isoformat(sep=" ")
            rows.append(dup)
        for r in rows:
            x = rnd.random()
            if x < 0.05:                                              # alt date format from a legacy POS
                r["show_datetime"] = datetime.strptime(r["show_datetime"], "%Y-%m-%d %H:%M").strftime("%d/%m/%Y %H:%M")
            r["format"] = rnd.choice([r["format"], r["format"], r["format"], f" {r['format'].lower()} ", r["format"].lower()])
        for r in rnd.sample(rows, max(1, len(rows) * 8 // 1000)):
            r["ticket_price"] = ""                                    # missing price -> impute
        for r in rnd.sample(rows, max(1, len(rows) * 5 // 1000)):
            r["tickets_sold"] = int(r["capacity"]) + rnd.randint(1, 15)   # oversold -> cap + flag
        for r in rnd.sample(rows, max(1, len(rows) * 3 // 1000)):
            r["tickets_sold"] = -rnd.randint(1, 5)                    # corrupt -> reject
        for r in rnd.sample(rows, max(1, len(rows) * 3 // 1000)):
            r["movie_id"] = "M999"                                    # unknown movie -> reject
        for r in rnd.sample(rows, max(1, len(rows) * 3 // 1000)):
            r["show_datetime"] = "TBD"                                # unparseable -> reject
        rnd.shuffle(rows)

        folder = f"{out}/screenings/dt={day.isoformat()}"
        os.makedirs(folder, exist_ok=True)
        with open(f"{folder}/screenings.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        n_rows += len(rows)
    print(f"{days} days, {n_rows} raw screening rows, {len(MOVIES)} movies, {len(THEATERS)} theaters -> {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--start", default="2025-01-01")
    ap.add_argument("--days", type=int, default=59)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    build(a.out, a.start, a.days, a.seed)
