.PHONY: setup test ingest full-refresh runs quality
setup:         ## install dependencies
	pip install -r requirements.txt
test:          ## offline unit tests (fake API)
	python -m pytest -q
ingest:        ## incremental run (first run = full load)
	python -m ingest
full-refresh:  ## ignore the watermark and reload the whole API window
	python -m ingest --full-refresh
runs:          ## audit trail of every run
	python -c "import duckdb; duckdb.connect('data/eco2mix.duckdb', read_only=True).sql('select * from ingestion_runs order by run_id').show()"
quality:       ## data quality checks on the local database
	python -m ingest.quality
