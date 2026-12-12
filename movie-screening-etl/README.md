# 🎬 Automated ETL Pipeline for Movie Screening Analysis

![CI](https://github.com/REPLACE/movie-screening-etl/actions/workflows/ci.yml/badge.svg)

An automated, idempotent ETL pipeline that ingests daily movie-screening drops from theatre systems, cleans and
validates them with **PySpark on AWS Glue**, stores curated **Parquet in S3**, and loads an analytics-ready star
schema in **Amazon Redshift**.

```mermaid
flowchart LR
    A[Theatre POS systems<br/>daily CSV drops] -->|dt=YYYY-MM-DD/| B[(S3 raw)]
    B --> C{{AWS Glue job<br/>PySpark}}
    C -->|valid rows<br/>Parquet, partitioned by show_date| D[(S3 curated)]
    C -->|rejected rows + reason| Q[(S3 quarantine)]
    C -->|DQ report JSON| Q
    D -->|COPY + idempotent upsert<br/>single transaction| E[(Amazon Redshift)]
    E --> F[SQL analytics / BI]
```

## What it does
| Stage | What happens |
|---|---|
| **Extract** | Reads Hive-style partitions `raw/screenings/dt=…`; `--start_date/--end_date` enable daily increments *and* back-fills |
| **Clean** | Trims/normalises text, parses two legacy date formats, casts types safely, **de-duplicates (latest `extract_ts` wins)** |
| **Validate** | Every row gets the *first* rule it violates; bad rows go to **S3 quarantine with a reason** instead of silently vanishing |
| **Repair** | Missing prices imputed from the theatre+format average; oversold shows capped at capacity — both **flagged** (`price_imputed`, `oversold_capped`) so analysts can exclude repairs |
| **Enrich** | `daypart`, weekday/weekend, `ticket/total revenue`, `occupancy_pct`, `days_since_release` (join to movie dimension) |
| **Quality gate** | Job **fails** (nothing published) if >5 % rows are rejected or row counts don't reconcile |
| **Load** | Parquet → Redshift via `COPY` into temp staging, then delete+insert upsert inside **one transaction** → re-running a day never duplicates |

## Quick start — no AWS needed
```bash
git clone https://github.com/REPLACE/movie-screening-etl.git && cd movie-screening-etl
pip install pandas
make demo      # pipeline (pandas reference) -> SQLite -> 8 analytics queries
make test      # 13 business-rule tests (+ Spark tests if pyspark is installed)
make data      # optional: regenerate the demo data (already committed, seed=7)
```
Real output is in [`docs/sample_output.md`](docs/sample_output.md). For example, the data-quality report:
```json
{ "raw_rows": 20536, "duplicates_removed": 177, "valid_rows": 20185, "rejected_rows": 174,
  "rejected_by_reason": {"invalid_tickets_sold": 59, "unknown_movie": 58, "invalid_show_datetime": 57},
  "prices_imputed": 116, "oversold_capped": 59 }
```

## Run the real Spark job locally
```bash
pip install pyspark          # also needs Java 11 or 17
python src/glue_job.py --local --raw_path data/raw --curated_path out/curated --quarantine_path out/quarantine
python -m unittest tests.test_spark_parity -v     # same rules on PySpark + row-by-row parity vs the pandas reference
```

## Run on AWS
1. One-time setup: [`docs/aws_setup.md`](docs/aws_setup.md) (bucket, IAM roles, Redshift Serverless).
2. `cp .env.example .env` → replace every `REPLACE_*` value, then:
```bash
set -a; source .env; set +a
python src/pipeline.py all --start 2025-01-01 --end 2025-02-28   # upload → deploy Glue job → run → load → verify
python src/pipeline.py run-job --start 2025-03-01 --end 2025-03-01   # daily increment
```
Then run [`sql/02_analytics.sql`](sql/02_analytics.sql) in the Redshift query editor (`SET search_path TO movies_dw;`).

## Design decisions (good interview material)
* **Pure transform functions** (`src/transforms.py`) — no I/O inside, so identical code runs in Glue, a laptop and unit tests.
* **Two implementations, one rulebook.** `tests/rule_cases.py` runs the *same* assertions against PySpark and a pandas reference; a full-dataset parity test compares them row by row.
* **Daily partitions + dynamic partition overwrite** — an incremental run replaces only the days it processed (monthly partitions would silently wipe earlier days).
* **Quarantine, don't drop** — rejects are kept with a reason for triage/replay; the reject *ratio* is a circuit breaker.
* **Idempotent loads** — staging table + delete/insert on the business key inside a transaction.
* **Redshift physical design** — `DISTKEY(theater_id)` + `SORTKEY(show_date)` on the fact, `DISTSTYLE ALL` on small dimensions.
* **Gotchas handled** — Spark's default INT96 timestamps (unreadable by `COPY`) → `TIMESTAMP_MICROS`; `_SUCCESS` marker files disabled; ANSI mode off so bad casts become NULLs that validation catches.
* **Redshift Data API** — no JDBC driver, VPN or open ports; credentials come from Secrets Manager.

## Repo map
```
data/generate_screenings.py   realistic dirty data generator        src/transforms.py   all business logic (PySpark)
src/glue_job.py               Glue entry point (also runs locally)  src/quality.py      DQ metrics + fail-fast gate
src/pipeline.py               boto3 orchestration                   src/schema.py       column contracts
sql/01_redshift_ddl.sql       star schema, dist/sort keys           sql/02_analytics.sql  8 business queries
local_demo/reference.py       pandas twin + SQLite loader           tests/              rule tests, Spark parity
```

## Sample outputs
`sample_output/` holds what the pipeline produces on the demo data: `dq_report.json`, `rejects_quarantine.csv` (every rejected row with its reason), `agg_daily_movie.csv` and the first 200 fact rows.

## Verification status
| Component | Status |
|---|---|
| Data generator, pandas reference, 8 analytics queries, 13 rule tests | ✅ executed and passing |
| PySpark transforms + Glue entry point | The `spark` job in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs the same rules on real PySpark and compares them row by row with the reference on every push. **Check that it is green** after your first push; if it is red, the failing test names the rule that differs |
| `pipeline.py`, Redshift DDL/COPY | ⚠️ not run against live AWS yet. Expect to adjust ARNs/permissions on first run, then add screenshots to `docs/images/` |
