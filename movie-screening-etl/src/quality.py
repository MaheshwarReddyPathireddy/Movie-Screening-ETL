"""Data-quality gate: compute metrics, print a report, fail the job when quality is unacceptable."""
import json

from pyspark.sql import functions as F

from schema import MAX_REJECT_RATIO


class DataQualityError(RuntimeError):
    pass


def compute_report(raw_count, out):
    fact, rejects, deduped = out["fact_screenings"], out["rejects"], out["deduped"]
    n_dedup = deduped.count()
    n_fact = fact.count()
    n_rej = rejects.count()
    by_reason = {r["reject_reason"]: r["n"] for r in rejects.groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    flags = fact.agg(F.sum(F.col("price_imputed").cast("int")).alias("imputed"),
                     F.sum(F.col("oversold_capped").cast("int")).alias("capped")).first()
    return {
        "raw_rows": raw_count, "duplicates_removed": raw_count - n_dedup, "deduped_rows": n_dedup,
        "valid_rows": n_fact, "rejected_rows": n_rej, "rejected_by_reason": by_reason,
        "reject_ratio": round(n_rej / n_dedup, 4) if n_dedup else 0.0,
        "prices_imputed": int(flags["imputed"] or 0), "oversold_capped": int(flags["capped"] or 0),
    }


def enforce(report):
    """Fail-fast checks. Raising makes the Glue run FAIL, so bad data never reaches Redshift."""
    problems = []
    if report["valid_rows"] == 0:
        problems.append("no valid rows produced")
    if report["reject_ratio"] > MAX_REJECT_RATIO:
        problems.append(f"reject ratio {report['reject_ratio']:.1%} exceeds {MAX_REJECT_RATIO:.0%}")
    if report["valid_rows"] + report["rejected_rows"] != report["deduped_rows"]:
        problems.append("row-count reconciliation failed (valid + rejected != deduped)")
    if problems:
        raise DataQualityError("; ".join(problems))


def to_json(report):
    return json.dumps(report, indent=2, sort_keys=True)
