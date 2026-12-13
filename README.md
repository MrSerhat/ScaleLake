# ScaleLake

[![CI](https://github.com/MrSerhat/ScaleLake/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MrSerhat/ScaleLake/actions/workflows/ci.yml)

ScaleLake measures how a Parquet layout affects a daily sales query and verifies Delta Lake
transactions, Iceberg partition evolution and targeted file compaction. The Parquet benchmark checks two layouts
against synthetic order totals for all 14 dates and collects Spark scan metrics.

## Review the project

- [Architecture and measurement method](ARCHITECTURE.md)
- [Measured comparison](evidence/parquet-benchmark.json). The local 200,000-order run selected
  four flat files and one date-partitioned file for January 7. Both layouts returned 14,286
  orders and 65,201,886 minor units.
- [Python tests](tests/test_smoke.py) and [Spark integration workflow](.github/workflows/ci.yml)
- [Delta transaction evidence](evidence/delta-verification.json) shows a successful append,
  duplicate-batch suppression, rejection of an incompatible amount type and reads of earlier versions.
- [Iceberg partition evolution evidence](evidence/iceberg-verification.json) shows both partition
  specifications, byte-identical original files and an unchanged historical date query.
- [Iceberg compaction evidence](evidence/iceberg-compaction.json) shows six files consolidated
  into one while preserving the table rows, a second partition and the prior snapshot.
- [Iceberg maintenance evidence](evidence/iceberg-maintenance.json) shows one expired snapshot
  and one orphan removed after a dry run, with both retained snapshots readable.
- [Distributed execution and HDFS replication](evidence/distributed-verification.json) records
  two Spark workers and a read of the same data after one HDFS DataNode was stopped.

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

The hosted workflow runs the Parquet check on a 14,000-row fixture.

## Verify Delta Lake

```sh
uv run --locked python -m scalelake delta
```

The experiment creates a local Delta Lake 3.3.3 table, retries a committed batch using
the same application ID and batch version, then attempts an incompatible write. It
checks that the retry and rejected write leave the table unchanged. A corrected batch
commits, and versioned reads verify the exact orders and totals in versions 0, 1 and 2.
The report is written to `artifacts/delta-verification.json`. GitHub Actions runs the same
experiment.

The first run downloads the two pinned Delta jars from Maven Central. The launcher verifies
their SHA-256 hashes before mounting them in the Spark container. Verified jars remain in
the ignored `artifacts/delta-jars` cache for offline reuse with the cached Spark image.
Downloads can use the Google Cloud Maven Central mirror when the primary host responds
with a rate limit or transient server error. Both routes use the same pinned checksums.

## Verify Apache Iceberg

```sh
uv run --locked python -m scalelake iceberg
```

The experiment creates an unpartitioned Iceberg v2 table in a temporary local Hadoop catalog,
adds a daily partition field and appends two orders. It verifies that the partition change
leaves the current snapshot and file list unchanged. The append retains the original files
byte for byte and writes new files under the daily specification. Reading the original
snapshot returns its original rows and date total.

The report is written to `artifacts/iceberg-verification.json`. The first run downloads the
SHA-256-pinned Apache Iceberg 1.10.2 runtime jar for Spark 3.5 and Scala 2.12 to the ignored
`artifacts/iceberg-jars` cache. Iceberg 1.10.2 supports the image's Java 11 runtime.
GitHub Actions runs the same experiment.

## Verify targeted Iceberg compaction

```sh
uv run --locked python -m scalelake iceberg-compact
```

The experiment writes eight one-order files across two daily partitions. Iceberg's
`rewrite_data_files` procedure applies bin-pack compaction to January 7. The
January 8 files stay byte-identical. The experiment verifies every row in the
current and previous snapshots and runs the same compaction again to check that
no new files or snapshot are created. The report is at
`artifacts/iceberg-compaction.json`. The byte totals describe the active files in
the target partition for this small fixture.

## Verify Iceberg retention and cleanup

```sh
uv run --locked python -m scalelake iceberg-maintenance
```

The command creates its own temporary local table and commits three snapshots. It
expires the oldest snapshot and verifies that the file unique to that snapshot
is removed. An orphan dry run then lists exactly one aged unreferenced file.
Cleanup removes that file and preserves a recent unreferenced file plus both
aged referenced files. The report at `artifacts/iceberg-maintenance.json` records
the two surviving query results and the empty follow-up dry run.

## Verify distributed Spark and HDFS recovery

```sh
uv run --locked python -m scalelake distributed
```

Use Docker with Linux x86-64 containers and about 7 GiB available to the engine. The first run
pulls the pinned Hadoop 3.4.3 image. The command creates an internal network, one Spark master,
two Spark workers, one HDFS NameNode and two DataNodes. It checks that two executor hosts
participate, writes date-partitioned Parquet to HDFS, and compares every daily aggregate with
independent fixture totals. `hdfs fsck` verifies two live replicas for each written block.

The verifier stops one DataNode, waits for HDFS to recognize the loss, checks that all blocks
retain one live replica, then starts a fresh Spark application to read the same result. It
removes the temporary project. Use `--rows` to choose 140 to 200,000 rows and `--output` to
save the report at a different location. By default it writes `artifacts/distributed-verification.json`.
This is a single-host experiment with separate Spark and HDFS processes. Timing describes the
fixture and host configuration. [Spark Standalone](https://spark.apache.org/docs/3.5.6/spark-standalone.html)
