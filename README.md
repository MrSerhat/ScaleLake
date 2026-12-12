# ScaleLake

[![CI](https://github.com/MrSerhat/ScaleLake/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MrSerhat/ScaleLake/actions/workflows/ci.yml)

ScaleLake measures how a Parquet layout affects a daily sales query. It writes the same
deterministic synthetic orders into flat files and files partitioned by order date, checks
both layouts against source totals for all 14 dates, and collects Spark scan metrics.

## Review the project

- [Architecture and measurement method](ARCHITECTURE.md)
- [Measured comparison](evidence/parquet-benchmark.json). The local 200,000-order run selected
  four flat files and one date-partitioned file for January 7. Both layouts returned 14,286
  orders and 65,201,886 minor units.
- [Python tests](tests/test_smoke.py) and [Spark integration workflow](.github/workflows/ci.yml)

## Run the benchmark

Use the Python version in `.python-version`, uv 0.13.9 and Docker with Linux x86-64
container support. The first run pulls the pinned Spark image when it is missing.

```sh
uv run --locked python -m scalelake benchmark
```

The command writes `artifacts/parquet-benchmark.json`. Use `--rows`, `--repeats` and
`--output` to choose the workload and report path. The default workload has 200,000 rows.
The report includes runtime, selected file count, selected file size, physical plans and
the input checksum. Selected file size is the combined size of the selected Parquet
files. Timings describe the local single-node experiment.

```sh
uv run --locked python -m pytest -q
```

The hosted workflow additionally runs Spark on a 14,000-row fixture and checks both query
results and file selection.
