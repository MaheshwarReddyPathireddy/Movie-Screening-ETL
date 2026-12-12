"""Runner-agnostic business-rule tests.  A 'runner' is a function (screening_rows, movies, theaters) ->
(fact: pandas.DataFrame, rejects: pandas.DataFrame).  Implemented by the pandas reference AND by PySpark, so
the *same* assertions prove both implementations obey the same rules."""

MOVIES = [{"movie_id": "M1", "title": "Echoes", "genre": " drama ", "rating": "pg", "runtime_min": "100",
           "release_date": "2025-01-01", "distributor": "X"}]
THEATERS = [{"theater_id": "T1", "theater_name": " Hall ", "city": "SEATTLE", "state": "wa", "screens": "5"}]


def row(**kw):
    base = {"screening_id": "S1", "theater_id": "T1", "screen_no": "1", "movie_id": "M1",
            "show_datetime": "2025-01-10 19:30", "format": "2D", "capacity": "100", "tickets_sold": "50",
            "ticket_price": "10.00", "concessions_revenue": "100.00", "extract_ts": "2025-01-11 02:00:00"}
    base.update({k: v for k, v in kw.items()})
    return base


class RuleCases:
    """Mixin. Subclasses set `self.run_pipeline(rows)` -> (fact_df, rejects_df)."""

    def one(self, **kw):
        fact, rej = self.run_pipeline([row(**kw)])
        return fact, rej

    def test_happy_path_metrics(self):
        fact, rej = self.one()
        self.assertEqual((len(fact), len(rej)), (1, 0))
        r = fact.iloc[0]
        self.assertAlmostEqual(float(r.ticket_revenue), 500.0, places=2)
        self.assertAlmostEqual(float(r.total_revenue), 600.0, places=2)
        self.assertAlmostEqual(float(r.occupancy_pct), 50.0, places=2)
        self.assertEqual((r.daypart, int(r.day_of_week), bool(r.is_weekend)), ("Evening", 5, False))   # Fri
        self.assertEqual((r.year_month, int(r.days_since_release), int(r.show_hour)), ("2025-01", 9, 19))

    def test_weekend_flag(self):
        fact, _ = self.one(show_datetime="2025-01-11 19:30")          # Saturday
        self.assertEqual((int(fact.iloc[0].day_of_week), bool(fact.iloc[0].is_weekend)), (6, True))
        fact, _ = self.one(show_datetime="2025-01-12 19:30")          # Sunday
        self.assertEqual((int(fact.iloc[0].day_of_week), bool(fact.iloc[0].is_weekend)), (7, True))

    def test_alternate_datetime_format(self):
        fact, _ = self.one(show_datetime="10/01/2025 19:30")
        self.assertEqual(str(fact.iloc[0].show_date), "2025-01-10")

    def test_format_normalised(self):
        fact, _ = self.one(format=" imax ")
        self.assertEqual(fact.iloc[0].format, "IMAX")

    def test_duplicates_latest_extract_wins(self):
        fact, rej = self.run_pipeline([row(tickets_sold="50", extract_ts="2025-01-11 02:00:00"),
                                       row(tickets_sold="55", extract_ts="2025-01-11 07:00:00")])
        self.assertEqual((len(fact), len(rej)), (1, 0))
        self.assertEqual(int(fact.iloc[0].tickets_sold), 55)

    def test_oversold_is_capped_and_flagged(self):
        fact, _ = self.one(tickets_sold="120")
        r = fact.iloc[0]
        self.assertEqual((int(r.tickets_sold), bool(r.oversold_capped)), (100, True))
        self.assertAlmostEqual(float(r.occupancy_pct), 100.0, places=2)
        self.assertAlmostEqual(float(r.ticket_revenue), 1000.0, places=2)

    def test_missing_price_imputed_from_peers(self):
        fact, rej = self.run_pipeline([
            row(screening_id="A", ticket_price="10.00", show_datetime="2025-01-10 13:00"),
            row(screening_id="B", ticket_price="14.00", show_datetime="2025-01-10 15:00"),
            row(screening_id="C", ticket_price="", show_datetime="2025-01-10 17:00")])
        self.assertEqual(len(rej), 0)
        c = fact[fact.screening_id == "C"].iloc[0]
        self.assertTrue(bool(c.price_imputed))
        self.assertAlmostEqual(float(c.ticket_price), 12.0, places=2)
        self.assertFalse(bool(fact[fact.screening_id == "A"].iloc[0].price_imputed))

    def test_missing_price_without_peers_is_rejected(self):
        fact, rej = self.one(ticket_price="")
        self.assertEqual((len(fact), rej.iloc[0].reject_reason), (0, "missing_price"))

    def test_daypart_boundaries(self):
        expect = {"2025-01-10 16:45": "Matinee", "2025-01-10 17:00": "Evening",
                  "2025-01-10 20:45": "Evening", "2025-01-10 21:00": "Late Night"}
        rows = [row(screening_id=f"S{i}", show_datetime=t) for i, t in enumerate(expect)]
        fact, _ = self.run_pipeline(rows)
        got = {f"S{i}": d for i, d in enumerate(expect.values())}
        for _, r in fact.iterrows():
            self.assertEqual(r.daypart, got[r.screening_id], r.screening_id)

    def test_rejection_reasons(self):
        cases = {
            "invalid_show_datetime": dict(show_datetime="TBD"),
            "invalid_capacity": dict(capacity="0"),
            "invalid_tickets_sold": dict(tickets_sold="-3"),
            "unknown_movie": dict(movie_id="M999"),
            "unknown_theater": dict(theater_id="T9"),
            "invalid_price": dict(ticket_price="-5"),
        }
        for reason, kw in cases.items():
            fact, rej = self.one(**kw)
            self.assertEqual(len(fact), 0, reason)
            self.assertEqual(rej.iloc[0].reject_reason, reason)

    def test_first_failing_rule_wins(self):
        _, rej = self.one(show_datetime="TBD", movie_id="M999")
        self.assertEqual(rej.iloc[0].reject_reason, "invalid_show_datetime")

    def test_row_count_reconciliation(self):
        rows = [row(screening_id=f"S{i}") for i in range(5)] + [row(screening_id="BAD", movie_id="NOPE"),
                                                                 row(screening_id="S0", tickets_sold="51", extract_ts="2025-01-12 00:00:00")]
        fact, rej = self.run_pipeline(rows)
        self.assertEqual(len(fact) + len(rej), 6)                     # 7 raw - 1 duplicate
