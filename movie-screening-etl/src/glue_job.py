"""AWS Glue (PySpark) entry point  -  ALSO runs on a laptop:  python src/glue_job.py --local ...

Glue job parameters (Job details > Job parameters):
  --raw_path        s3://YOUR_BUCKET/raw
  --curated_path    s3://YOUR_BUCKET/curated
  --quarantine_path s3://YOUR_BUCKET/quarantine
  --start_date 2025-01-01 --end_date 2025-02-28      (optional: backfill / daily increment window)
"""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
import quality                                   # noqa: E402
from transforms import run_transforms            # noqa: E402

try:                                             # present only inside AWS Glue
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    IN_GLUE = True
except ImportError:
    IN_GLUE = False

OPTIONAL = ("start_date", "end_date")


def parse_args():
    names = ["raw_path", "curated_path", "quarantine_path"]
    if IN_GLUE:
        names.append("JOB_NAME")
        present = [o for o in OPTIONAL if f"--{o}" in sys.argv]
        return getResolvedOptions(sys.argv, names + present)
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", action="store_true")
    for n in names + list(OPTIONAL):
        ap.add_argument(f"--{n}")
    return vars(ap.parse_args())


def main():
    args = parse_args()
    if IN_GLUE:
        sc = SparkContext()
        glue = GlueContext(sc)
        spark = glue.spark_session
        job = Job(glue)
        job.init(args["JOB_NAME"], args)
    else:
        spark = SparkSession.builder.master("local[*]").appName("movie-etl-local").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

    raw, cur, qua = args["raw_path"].rstrip("/"), args["curated_path"].rstrip("/"), args["quarantine_path"].rstrip("/")
    csv = lambda p: spark.read.option("header", True).option("inferSchema", False).option("multiLine", False).csv(p)

    # Hive-style folders dt=YYYY-MM-DD are discovered as a column -> cheap partition pruning for incremental runs
    screenings = spark.read.option("header", True).option("inferSchema", False).option("basePath", f"{raw}/screenings").csv(f"{raw}/screenings")
    if args.get("start_date"):
        screenings = screenings.filter(F.col("dt") >= args["start_date"])
    if args.get("end_date"):
        screenings = screenings.filter(F.col("dt") <= args["end_date"])
    screenings = screenings.drop("dt")
    raw_count = screenings.count()
    print(f"[extract] raw screening rows: {raw_count}")

    out = run_transforms(spark, screenings, csv(f"{raw}/movies.csv"), csv(f"{raw}/theaters.csv"))

    report = quality.compute_report(raw_count, out)
    print("[quality]\n" + quality.to_json(report))
    spark.createDataFrame([(quality.to_json(report),)], ["report"]).coalesce(1).write.mode("overwrite").text(f"{qua}/dq_report")
    out["rejects"].write.mode("overwrite").parquet(f"{qua}/rejects")        # keep bad rows for triage / replay
    quality.enforce(report)                                                  # raises -> job FAILS before anything is published

    # ---- load: Parquet (columnar + compressed), one folder per show_date.
    # Daily partitions + dynamic partition overwrite => an incremental run replaces ONLY the days it processed
    # (monthly partitions would silently wipe earlier days of the month).  `part_dt` lives in the path only,
    # so Redshift COPY sees exactly the table's columns.
    spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")  # no _SUCCESS files in COPY prefix
    for name in ("fact_screenings", "agg_daily_movie"):
        (out[name].withColumn("part_dt", F.col("show_date").cast("string"))
            .write.mode("overwrite").partitionBy("part_dt").parquet(f"{cur}/{name}"))
    out["dim_movie"].coalesce(1).write.mode("overwrite").parquet(f"{cur}/dim_movie")
    out["dim_theater"].coalesce(1).write.mode("overwrite").parquet(f"{cur}/dim_theater")
    print("[load] curated datasets written to", cur)

    if IN_GLUE:
        job.commit()
    else:
        spark.stop()


if __name__ == "__main__":
    main()
