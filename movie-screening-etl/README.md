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
| **Extract** | Reads raw screening data from the S3 raw folder using Hive-style date partitions (`raw/screenings/dt=...`). |
| **Clean** | Cleans and processes the data by trimming text, standardising formats, parsing dates and correcting data types. |
| **Validate** | Checks records against predefined validation rules. Invalid records are moved to an S3 quarantine folder with the reason for rejection. |
| **Repair** | Replaces missing values using statistical measures such as averages and corrects oversold ticket counts based on theatre capacity. |
| **Enrich** | Normalises data and creates new columns such as `daypart`, `weekday/weekend`, `ticket_revenue`, `total_revenue`, `occupancy_pct` and `days_since_release`. |
| **Quality gate** | Job fails if rejected records exceed 5% or row counts do not reconcile. No data is published if quality checks fail. |
| **Load** | Loads processed data in Parquet format into Amazon Redshift using a staging table and transactional upsert to prevent duplicates during reruns. |
