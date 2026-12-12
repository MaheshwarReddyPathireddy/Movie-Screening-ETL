.PHONY: data demo test spark clean
data:   ## regenerate the demo data (deterministic, seed=7)
	python3 data/generate_screenings.py --out data/raw
demo:   ## pandas pipeline -> SQLite -> analytics queries -> docs/sample_output.md
	python3 local_demo/run_local.py
test:   ## business-rule tests (Spark tests auto-skip if pyspark is missing)
	python3 -m unittest discover tests -v
spark:  ## run the real PySpark job locally (needs Java + pyspark)
	python3 src/glue_job.py --local --raw_path data/raw --curated_path out/curated --quarantine_path out/quarantine
clean:
	rm -rf out build local_demo/warehouse.db; find . -name __pycache__ -prune -exec rm -rf {} +
