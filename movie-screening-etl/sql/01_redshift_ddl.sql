-- Movie screening warehouse (Amazon Redshift / Redshift Serverless)
-- Column order MUST match the Parquet written by glue_job.py (see src/schema.py) - COPY maps by position.
CREATE SCHEMA IF NOT EXISTS movies_dw;

CREATE TABLE IF NOT EXISTS movies_dw.dim_movie (
    movie_id     VARCHAR(10)  NOT NULL,
    title        VARCHAR(120),
    genre        VARCHAR(30),
    rating       VARCHAR(8),
    runtime_min  INT,
    release_date DATE,
    distributor  VARCHAR(40),
    PRIMARY KEY (movie_id)
) DISTSTYLE ALL SORTKEY (movie_id);

CREATE TABLE IF NOT EXISTS movies_dw.dim_theater (
    theater_id   VARCHAR(10) NOT NULL,
    theater_name VARCHAR(80),
    city         VARCHAR(50),
    state        CHAR(2),
    screens      INT,
    PRIMARY KEY (theater_id)
) DISTSTYLE ALL SORTKEY (theater_id);

-- Grain: one row per screening (a movie on a screen at a time).
CREATE TABLE IF NOT EXISTS movies_dw.fact_screenings (
    screening_id        VARCHAR(30)   NOT NULL,
    theater_id          VARCHAR(10)   NOT NULL,
    screen_no           INT,
    movie_id            VARCHAR(10)   NOT NULL,
    show_ts             TIMESTAMP     NOT NULL,
    show_date           DATE          NOT NULL,
    year_month          CHAR(7),
    show_hour           INT,
    day_of_week         INT,                -- 1=Mon .. 7=Sun
    is_weekend          BOOLEAN,
    daypart             VARCHAR(12),
    format              VARCHAR(6),
    capacity            INT,
    tickets_sold        INT,
    ticket_price        DECIMAL(8,2),
    price_imputed       BOOLEAN,            -- data-lineage flags: analysts can exclude repaired rows
    oversold_capped     BOOLEAN,
    ticket_revenue      DECIMAL(12,2),
    concessions_revenue DECIMAL(10,2),
    total_revenue       DECIMAL(12,2),
    occupancy_pct       DECIMAL(5,2),
    days_since_release  INT,
    PRIMARY KEY (screening_id)
) DISTSTYLE KEY DISTKEY (theater_id) SORTKEY (show_date);

CREATE TABLE IF NOT EXISTS movies_dw.agg_daily_movie (
    show_date         DATE         NOT NULL,
    movie_id          VARCHAR(10)  NOT NULL,
    screenings        INT,
    theaters          INT,
    tickets_sold      BIGINT,
    total_revenue     DECIMAL(14,2),
    avg_occupancy_pct DECIMAL(5,2),
    PRIMARY KEY (show_date, movie_id)
) DISTSTYLE KEY DISTKEY (movie_id) SORTKEY (show_date);

CREATE TABLE IF NOT EXISTS movies_dw.etl_run_log (
    run_ts       TIMESTAMP,
    window_start DATE,
    window_end   DATE,
    fact_rows    BIGINT
);
