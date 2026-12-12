"""Rules against the pandas reference (runs anywhere):   python -m unittest discover tests -v"""
import os
import sys
import unittest

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "local_demo"))
from reference import run_reference  # noqa: E402
from rule_cases import MOVIES, THEATERS, RuleCases  # noqa: E402


def blank_to_na(df):
    return df.replace("", pd.NA)


class ReferenceRules(RuleCases, unittest.TestCase):
    def run_pipeline(self, rows):
        out = run_reference(blank_to_na(pd.DataFrame(rows, dtype=str)), pd.DataFrame(MOVIES, dtype=str),
                            pd.DataFrame(THEATERS, dtype=str))
        return out["fact_screenings"], out["rejects"]

    def test_dimension_cleaning(self):
        out = run_reference(blank_to_na(pd.DataFrame([], columns=list(__import__("schema").RAW_SCREENING_COLS), dtype=str)),
                            pd.DataFrame(MOVIES, dtype=str), pd.DataFrame(THEATERS, dtype=str))
        self.assertEqual(out["dim_movie"].iloc[0].genre, "Drama")
        self.assertEqual(out["dim_movie"].iloc[0].rating, "PG")
        t = out["dim_theater"].iloc[0]
        self.assertEqual((t.theater_name, t.city, t.state), ("Hall", "Seattle", "WA"))


if __name__ == "__main__":
    unittest.main()
