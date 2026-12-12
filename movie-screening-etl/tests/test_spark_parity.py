"""Run the SAME rule tests against the PySpark implementation + compare it row-by-row with the pandas reference
on the full generated dataset.   Skipped automatically when pyspark isn't installed.

    pip install pyspark pandas && python -m unittest tests.test_spark_parity -v
"""
import os
import sys
import unittest

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
for p in (HERE, os.path.join(ROOT, "src"), os.path.join(ROOT, "local_demo")):
    sys.path.insert(0, p)

try:
    from pyspark.sql import SparkSession
except ImportError:                                   # pragma: no cover
    SparkSession = None

from rule_cases import MOVIES, THEATERS, RuleCases  # noqa: E402
from schema import RAW_SCREENING_COLS  # noqa: E402


def spark_session():
    return (SparkSession.builder.master("local[2]").appName("tests").config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false").getOrCreate())


def to_df(spark, rows, cols):
    clean = [tuple(None if r.get(c, "") == "" else r[c] for c in cols) for r in rows]
    return spark.createDataFrame(clean, ",".join(f"{c} string" for c in cols))


def pdf(sdf):
    """Spark -> pandas without toPandas(): avoids pandas/pyarrow version coupling."""
    df = pd.DataFrame([r.asDict() for r in sdf.collect()], columns=sdf.columns)
    for c in df.columns:                              # Decimal -> float for comparisons
        if len(df) and df[c].map(lambda x: x.__class__.__name__ == "Decimal").any():
            df[c] = df[c].astype(float)
    return df


@unittest.skipIf(SparkSession is None, "pyspark not installed")
class SparkRules(RuleCases, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_session()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def run_pipeline(self, rows):
        from transforms import run_transforms
        s = to_df(self.spark, rows, RAW_SCREENING_COLS) if rows else self.spark.createDataFrame([], ",".join(f"{c} string" for c in RAW_SCREENING_COLS))
        m = to_df(self.spark, MOVIES, list(MOVIES[0]))
        t = to_df(self.spark, THEATERS, list(THEATERS[0]))
        out = run_transforms(self.spark, s, m, t)
        return pdf(out["fact_screenings"]), pdf(out["rejects"])


@unittest.skipIf(SparkSession is None, "pyspark not installed")
class SparkMatchesReference(unittest.TestCase):
    def test_full_dataset_parity(self):
        from reference import read_raw, run_reference
        from transforms import run_transforms
        raw = os.path.join(ROOT, "data", "raw")
        if not os.path.exists(raw):
            self.skipTest("run data/generate_screenings.py first")
        spark = spark_session()
        try:
            rd = lambda p: spark.read.option("header", True).csv(p)
            out = run_transforms(spark, rd(f"{raw}/screenings").drop("dt"), rd(f"{raw}/movies.csv"), rd(f"{raw}/theaters.csv"))
            sp_fact = pdf(out["fact_screenings"]).sort_values("screening_id").reset_index(drop=True)
            sp_rej = pdf(out["rejects"])
            ref = run_reference(*read_raw(raw))
            rf_fact = ref["fact_screenings"]

            self.assertEqual(len(sp_fact), len(rf_fact))
            self.assertEqual(list(sp_fact.screening_id), list(rf_fact.screening_id))
            self.assertEqual(sp_rej.reject_reason.value_counts().to_dict(), ref["rejects"].reject_reason.value_counts().to_dict())
            for c in ("tickets_sold", "capacity", "day_of_week", "days_since_release", "show_hour"):
                self.assertTrue((sp_fact[c].astype(int) == rf_fact[c].astype(int)).all(), c)
            for c in ("ticket_price", "ticket_revenue", "total_revenue", "occupancy_pct"):
                self.assertLess((sp_fact[c].astype(float) - rf_fact[c].astype(float)).abs().max(), 0.011, c)
            for c in ("price_imputed", "oversold_capped", "is_weekend"):
                self.assertTrue((sp_fact[c].astype(bool) == rf_fact[c].astype(bool)).all(), c)
            self.assertTrue((sp_fact.daypart == rf_fact.daypart).all())
            self.assertTrue((sp_fact.format == rf_fact.format).all())
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
