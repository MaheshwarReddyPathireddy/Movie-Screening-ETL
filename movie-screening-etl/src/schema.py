"""Column contracts shared by PySpark job, pandas reference, Redshift DDL and tests."""
RAW_SCREENING_COLS = ["screening_id", "theater_id", "screen_no", "movie_id", "show_datetime", "format",
                      "capacity", "tickets_sold", "ticket_price", "concessions_revenue", "extract_ts"]

FACT_COLS = ["screening_id", "theater_id", "screen_no", "movie_id", "show_ts", "show_date", "year_month",
             "show_hour", "day_of_week", "is_weekend", "daypart", "format", "capacity", "tickets_sold",
             "ticket_price", "price_imputed", "oversold_capped", "ticket_revenue", "concessions_revenue",
             "total_revenue", "occupancy_pct", "days_since_release"]

DIM_MOVIE_COLS = ["movie_id", "title", "genre", "rating", "runtime_min", "release_date", "distributor"]
DIM_THEATER_COLS = ["theater_id", "theater_name", "city", "state", "screens"]
AGG_COLS = ["show_date", "movie_id", "screenings", "theaters", "tickets_sold", "total_revenue", "avg_occupancy_pct"]
REJECT_COLS = RAW_SCREENING_COLS + ["reject_reason"]

REJECT_REASONS = ["missing_screening_id", "invalid_show_datetime", "invalid_capacity", "invalid_tickets_sold",
                  "unknown_movie", "unknown_theater", "missing_price", "invalid_price"]

DAYPARTS = {"Matinee": "hour < 17", "Evening": "17 <= hour < 21", "Late Night": "hour >= 21"}
MAX_REJECT_RATIO = 0.05          # job fails if more than 5% of de-duplicated rows are rejected
