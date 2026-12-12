"""All business logic as pure DataFrame -> DataFrame functions (no I/O), so the same code runs in
AWS Glue, EMR, Databricks, a laptop, and in unit tests.  Targets Spark 3.3-3.5 (Glue 4.0 / 5.0).

Pipeline:  raw (all-string) -> normalise -> de-duplicate (latest extract wins) -> join dims
           -> validate (quarantine rejects with a reason) -> impute / cap -> derive metrics -> aggregate
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from schema import AGG_COLS, DIM_MOVIE_COLS, DIM_THEATER_COLS, FACT_COLS, RAW_SCREENING_COLS, REJECT_COLS


def configure(spark: SparkSession):
    spark.conf.set("spark.sql.ansi.enabled", "false")                   # bad casts -> NULL (then validated), not a crash
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")    # strict, predictable datetime parsing
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # re-runs only replace touched partitions
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # Redshift COPY can't read Spark's default INT96


# ----------------------------------------------------------------------------------- dimensions
def clean_movies(raw: DataFrame) -> DataFrame:
    return (raw.select(
        F.trim("movie_id").alias("movie_id"),
        F.trim("title").alias("title"),
        F.initcap(F.trim("genre")).alias("genre"),
        F.upper(F.trim("rating")).alias("rating"),
        F.col("runtime_min").cast("int").alias("runtime_min"),
        F.to_date("release_date").alias("release_date"),
        F.trim("distributor").alias("distributor"),
    ).dropDuplicates(["movie_id"]).select(*DIM_MOVIE_COLS))


def clean_theaters(raw: DataFrame) -> DataFrame:
    return (raw.select(
        F.trim("theater_id").alias("theater_id"),
        F.trim("theater_name").alias("theater_name"),
        F.initcap(F.trim("city")).alias("city"),
        F.upper(F.trim("state")).alias("state"),
        F.col("screens").cast("int").alias("screens"),
    ).dropDuplicates(["theater_id"]).select(*DIM_THEATER_COLS))


# ----------------------------------------------------------------------------------- screenings
def normalise_and_dedupe(raw: DataFrame):
    """Cast + trim every raw column and keep ONE row per screening_id (latest extract_ts wins)."""
    s = raw.select(*[F.trim(F.col(c)).alias(c) for c in RAW_SCREENING_COLS])
    s = (s.withColumn("show_ts", F.coalesce(F.to_timestamp("show_datetime", "yyyy-MM-dd HH:mm"),
                                            F.to_timestamp("show_datetime", "dd/MM/yyyy HH:mm")))
          .withColumn("format", F.upper("format"))
          .withColumn("screen_no", F.col("screen_no").cast("int"))
          .withColumn("capacity", F.col("capacity").cast("int"))
          .withColumn("tickets_sold", F.col("tickets_sold").cast("int"))
          .withColumn("ticket_price", F.col("ticket_price").cast("decimal(8,2)"))
          .withColumn("concessions_revenue", F.coalesce(F.col("concessions_revenue").cast("decimal(10,2)"),
                                                        F.lit(0).cast("decimal(10,2)")))
          .withColumn("extract_ts", F.to_timestamp("extract_ts")))
    w = Window.partitionBy("screening_id").orderBy(F.col("extract_ts").desc_nulls_last())
    return s.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def validate_and_split(deduped: DataFrame, movies: DataFrame, theaters: DataFrame):
    """Attach dimension attributes, tag each row with the FIRST rule it violates, split valid / rejected."""
    # average price per (theater, format) -> used only to impute a missing price
    wp = Window.partitionBy("theater_id", "format")
    d = (deduped
         .withColumn("fallback_price", F.round(F.avg("ticket_price").over(wp), 2))
         .join(F.broadcast(movies.select("movie_id", F.col("title").alias("_title"), "release_date")), "movie_id", "left")
         .join(F.broadcast(theaters.select("theater_id", F.col("theater_name").alias("_tname"))), "theater_id", "left"))

    reason = (F.when(F.col("screening_id").isNull() | (F.col("screening_id") == ""), "missing_screening_id")
               .when(F.col("show_ts").isNull(), "invalid_show_datetime")
               .when(F.col("capacity").isNull() | (F.col("capacity") <= 0), "invalid_capacity")
               .when(F.col("tickets_sold").isNull() | (F.col("tickets_sold") < 0), "invalid_tickets_sold")
               .when(F.col("_title").isNull(), "unknown_movie")
               .when(F.col("_tname").isNull(), "unknown_theater")
               .when(F.col("ticket_price").isNull() & F.col("fallback_price").isNull(), "missing_price")
               .when(F.col("ticket_price") <= 0, "invalid_price"))
    tagged = d.withColumn("reject_reason", reason)
    rejects = (tagged.filter(F.col("reject_reason").isNotNull())
               .withColumn("show_datetime", F.coalesce(F.col("show_datetime"), F.lit("")))
               .select(*REJECT_COLS))
    valid = tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason", "_title", "_tname")
    return valid, rejects


def build_fact(valid: DataFrame) -> DataFrame:
    price = F.coalesce("ticket_price", "fallback_price")
    tickets = F.least(F.col("tickets_sold"), F.col("capacity"))
    ticket_rev = (tickets * price).cast("decimal(12,2)")
    dow = ((F.dayofweek("show_ts") + 5) % 7) + 1                       # ISO: 1=Mon .. 7=Sun
    hour = F.hour("show_ts")
    f = (valid
         .withColumn("price_imputed", F.col("ticket_price").isNull())
         .withColumn("oversold_capped", F.col("tickets_sold") > F.col("capacity"))
         .withColumn("show_date", F.to_date("show_ts"))
         .withColumn("year_month", F.date_format("show_ts", "yyyy-MM"))
         .withColumn("show_hour", hour.cast("int"))
         .withColumn("day_of_week", dow.cast("int"))
         .withColumn("is_weekend", dow >= 6)
         .withColumn("daypart", F.when(hour < 17, "Matinee").when(hour < 21, "Evening").otherwise("Late Night"))
         .withColumn("ticket_revenue", ticket_rev)
         .withColumn("occupancy_pct", F.round(tickets * 100.0 / F.col("capacity"), 2).cast("decimal(5,2)"))
         .withColumn("days_since_release", F.datediff("show_date", "release_date"))
         .withColumn("ticket_price", price.cast("decimal(8,2)"))
         .withColumn("tickets_sold", tickets.cast("int"))
         .withColumn("total_revenue", (ticket_rev + F.col("concessions_revenue")).cast("decimal(12,2)")))
    return f.select(*FACT_COLS)


def build_daily_movie_agg(fact: DataFrame) -> DataFrame:
    return (fact.groupBy("show_date", "movie_id").agg(
        F.count("*").cast("int").alias("screenings"),
        F.countDistinct("theater_id").cast("int").alias("theaters"),
        F.sum("tickets_sold").cast("long").alias("tickets_sold"),
        F.sum("total_revenue").cast("decimal(14,2)").alias("total_revenue"),
        F.round(F.avg("occupancy_pct"), 2).cast("decimal(5,2)").alias("avg_occupancy_pct"),
    ).select(*AGG_COLS))


def run_transforms(spark, raw_screenings, raw_movies, raw_theaters):
    configure(spark)
    movies, theaters = clean_movies(raw_movies), clean_theaters(raw_theaters)
    deduped = normalise_and_dedupe(raw_screenings).cache()
    valid, rejects = validate_and_split(deduped, movies, theaters)
    fact = build_fact(valid)
    return {"dim_movie": movies, "dim_theater": theaters, "fact_screenings": fact,
            "agg_daily_movie": build_daily_movie_agg(fact), "rejects": rejects, "deduped": deduped}
