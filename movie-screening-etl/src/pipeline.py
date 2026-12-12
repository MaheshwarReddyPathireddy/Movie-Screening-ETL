"""Orchestrates the whole cloud pipeline with boto3 (no console clicking):

    python src/pipeline.py upload-data              # local data/raw  -> s3://BUCKET/raw
    python src/pipeline.py deploy-job               # ship code + create/update the Glue job
    python src/pipeline.py run-job   [--start 2025-01-01 --end 2025-02-28]
    python src/pipeline.py load      [--start ... --end ...]   # S3 curated -> Redshift (upsert)
    python src/pipeline.py all       [--start ... --end ...]   # everything above, in order
    python src/pipeline.py check                    # row counts in Redshift

All configuration comes from environment variables - copy .env.example and replace the placeholders.
"""
import argparse
import os
import re
import sys
import time
import zipfile
from datetime import date, timedelta

import boto3
from botocore.exceptions import ClientError

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
SCHEMA = "movies_dw"


def need(name):
    v = os.environ.get(name)
    if not v or v.startswith("REPLACE"):
        sys.exit(f"Set {name} (see .env.example)")
    return v


def cfg():
    return {
        "region": os.environ.get("AWS_REGION", "us-east-1"),
        "bucket": need("S3_BUCKET"),
        "glue_role": need("GLUE_ROLE_ARN"),
        "job": os.environ.get("GLUE_JOB_NAME", "movie-screening-etl"),
        "rs_db": os.environ.get("REDSHIFT_DB", "dev"),
        "rs_workgroup": os.environ.get("REDSHIFT_WORKGROUP"),            # Redshift Serverless
        "rs_cluster": os.environ.get("REDSHIFT_CLUSTER_ID"),             # ...or provisioned cluster
        "rs_secret": os.environ.get("REDSHIFT_SECRET_ARN"),              # Secrets Manager (preferred) ...
        "rs_user": os.environ.get("REDSHIFT_DB_USER"),                   # ...or temporary-credentials user
        "rs_role": need("REDSHIFT_IAM_ROLE_ARN"),                        # role Redshift assumes to read S3
    }


# ---------------------------------------------------------------------------- S3
def upload_data(c):
    s3, n = boto3.client("s3", region_name=c["region"]), 0
    base = os.path.join(ROOT, "data", "raw")
    for dp, _, files in os.walk(base):
        for f in files:
            full = os.path.join(dp, f)
            key = "raw/" + os.path.relpath(full, base).replace(os.sep, "/")
            s3.upload_file(full, c["bucket"], key)
            n += 1
    print(f"uploaded {n} files -> s3://{c['bucket']}/raw/")


# ---------------------------------------------------------------------------- Glue
def deploy_job(c):
    s3, glue = boto3.client("s3", region_name=c["region"]), boto3.client("glue", region_name=c["region"])
    zpath = os.path.join(ROOT, "build", "etl_libs.zip")
    os.makedirs(os.path.dirname(zpath), exist_ok=True)
    with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as z:
        for m in ("schema.py", "transforms.py", "quality.py"):
            z.write(os.path.join(HERE, m), m)
    s3.upload_file(os.path.join(HERE, "glue_job.py"), c["bucket"], "scripts/glue_job.py")
    s3.upload_file(zpath, c["bucket"], "scripts/etl_libs.zip")

    b = c["bucket"]
    spec = dict(
        Role=c["glue_role"],
        Command={"Name": "glueetl", "ScriptLocation": f"s3://{b}/scripts/glue_job.py", "PythonVersion": "3"},
        DefaultArguments={
            "--extra-py-files": f"s3://{b}/scripts/etl_libs.zip",
            "--raw_path": f"s3://{b}/raw", "--curated_path": f"s3://{b}/curated", "--quarantine_path": f"s3://{b}/quarantine",
            "--TempDir": f"s3://{b}/tmp/", "--job-language": "python", "--enable-metrics": "true",
            "--enable-continuous-cloudwatch-log": "true", "--enable-glue-datacatalog": "true",
        },
        GlueVersion="4.0", WorkerType="G.1X", NumberOfWorkers=2, Timeout=30, MaxRetries=0,
    )
    try:
        glue.get_job(JobName=c["job"])
        glue.update_job(JobName=c["job"], JobUpdate=spec)
        print(f"updated Glue job {c['job']}")
    except glue.exceptions.EntityNotFoundException:
        glue.create_job(Name=c["job"], **spec)
        print(f"created Glue job {c['job']}")


def run_job(c, start, end):
    glue = boto3.client("glue", region_name=c["region"])
    args = {}
    if start:
        args["--start_date"] = start
    if end:
        args["--end_date"] = end
    run_id = glue.start_job_run(JobName=c["job"], Arguments=args)["JobRunId"]
    print("started", run_id)
    while True:
        r = glue.get_job_run(JobName=c["job"], RunId=run_id)["JobRun"]
        state = r["JobRunState"]
        print(f"  {state}  ({r.get('ExecutionTime', 0)}s)")
        if state in ("SUCCEEDED", "FAILED", "ERROR", "TIMEOUT", "STOPPED"):
            if state != "SUCCEEDED":
                sys.exit(f"Glue run {state}: {r.get('ErrorMessage', '')}  (check CloudWatch logs + s3://{c['bucket']}/quarantine/)")
            return
        time.sleep(20)


# ---------------------------------------------------------------------------- Redshift (Data API: no driver, no VPC plumbing)
def rs_client(c):
    return boto3.client("redshift-data", region_name=c["region"])


def _target(c):
    t = {"Database": c["rs_db"]}
    if c["rs_workgroup"]:
        t["WorkgroupName"] = c["rs_workgroup"]
    else:
        t["ClusterIdentifier"] = need("REDSHIFT_CLUSTER_ID")
    if c["rs_secret"]:
        t["SecretArn"] = c["rs_secret"]
    elif c["rs_user"]:
        t["DbUser"] = c["rs_user"]
    return t


def wait(rs, sid):
    while True:
        d = rs.describe_statement(Id=sid)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            if d["Status"] != "FINISHED":
                sys.exit(f"Redshift statement {d['Status']}: {d.get('Error')}")
            return d
        time.sleep(2)


def run_sql_batch(c, statements):
    """All statements run in ONE transaction: either the whole load commits or nothing does."""
    rs = rs_client(c)
    sid = rs.batch_execute_statement(Sqls=statements, **_target(c))["Id"]
    return wait(rs, sid)


def days(start, end):
    d, e = date.fromisoformat(start), date.fromisoformat(end)
    while d <= e:
        yield d.isoformat()
        d += timedelta(days=1)


def load(c, start, end):
    ddl = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "sql", "01_redshift_ddl.sql")).read())
    run_sql_batch(c, [s.strip() for s in ddl.split(";") if s.strip()])
    base, role = f"s3://{c['bucket']}/curated", c["rs_role"]
    copy = lambda tbl, prefix: f"COPY {tbl} FROM '{base}/{prefix}/' IAM_ROLE '{role}' FORMAT AS PARQUET"
    S = SCHEMA
    st = [f"DELETE FROM {S}.dim_movie", copy(f"{S}.dim_movie", "dim_movie"),
          f"DELETE FROM {S}.dim_theater", copy(f"{S}.dim_theater", "dim_theater"),
          f"CREATE TEMP TABLE stg_fact (LIKE {S}.fact_screenings)",
          f"CREATE TEMP TABLE stg_agg (LIKE {S}.agg_daily_movie)"]
    if start and end:                                    # incremental: only the requested days
        for d in days(start, end):
            st += [copy("stg_fact", f"fact_screenings/part_dt={d}"), copy("stg_agg", f"agg_daily_movie/part_dt={d}")]
    else:                                                # full refresh of the whole prefix
        st += [copy("stg_fact", "fact_screenings"), copy("stg_agg", "agg_daily_movie")]
    st += [  # idempotent upsert: delete matching keys, insert fresh rows (re-running a day never duplicates)
        f"DELETE FROM {S}.fact_screenings USING stg_fact WHERE fact_screenings.screening_id = stg_fact.screening_id",
        f"INSERT INTO {S}.fact_screenings SELECT * FROM stg_fact",
        f"DELETE FROM {S}.agg_daily_movie USING stg_agg WHERE agg_daily_movie.show_date = stg_agg.show_date "
        f"AND agg_daily_movie.movie_id = stg_agg.movie_id",
        f"INSERT INTO {S}.agg_daily_movie SELECT * FROM stg_agg",
        f"INSERT INTO {S}.etl_run_log SELECT GETDATE(), {'DATE ' + repr(start) if start else 'NULL'}, "
        f"{'DATE ' + repr(end) if end else 'NULL'}, COUNT(*) FROM stg_fact",
    ]
    run_sql_batch(c, st)
    print("loaded into Redshift")


def check(c):
    rs = rs_client(c)
    for t in ("dim_movie", "dim_theater", "fact_screenings", "agg_daily_movie"):
        sid = rs.execute_statement(Sql=f"SELECT COUNT(*) FROM {SCHEMA}.{t}", **_target(c))["Id"]
        wait(rs, sid)
        print(f"{t:<18}", rs.get_statement_result(Id=sid)["Records"][0][0]["longValue"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["upload-data", "deploy-job", "run-job", "load", "check", "all"])
    ap.add_argument("--start")
    ap.add_argument("--end")
    a = ap.parse_args()
    for d in (a.start, a.end):
        if d:
            date.fromisoformat(d)                        # fail fast on malformed dates (they end up inside SQL)
    c = cfg()
    if a.step in ("upload-data", "all"):
        upload_data(c)
    if a.step in ("deploy-job", "all"):
        deploy_job(c)
    if a.step in ("run-job", "all"):
        run_job(c, a.start, a.end)
    if a.step in ("load", "all"):
        load(c, a.start, a.end)
    if a.step in ("check", "all"):
        check(c)
