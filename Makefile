.DEFAULT_GOAL := run

install:
	uv add duckdb 'pyiceberg[pyarrow,sql-sqlite]'

run: 
	uv run bench.py
	uv run metadata_bench.py
