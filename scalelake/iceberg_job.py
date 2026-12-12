"""Verify snapshot reads and metadata-only partition evolution in Iceberg."""

import hashlib
import json
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession

TABLE = "lake.demo.orders"
SCHEMA = "order_id BIGINT, event_date DATE, amount_minor BIGINT"
FILTER_DATE = date(2025, 1, 7)
INITIAL = [(201, FILTER_DATE, 650), (202, date(2025, 1, 8), 250)]
APPEND = [(203, FILTER_DATE, 475), (204, date(2025, 1, 9), 125)]


def append(spark, rows):
    spark.createDataFrame(rows, SCHEMA).writeTo(TABLE).append()


def snapshots(spark):
    rows = spark.sql(f"SELECT snapshot_id, parent_id, operation FROM {TABLE}.snapshots").collect()
    return {row.snapshot_id: (row.parent_id, row.operation) for row in rows}


def files(spark):
    rows = spark.sql(f"SELECT file_path, spec_id, record_count FROM {TABLE}.files").collect()
    return {row.file_path: (row.spec_id, row.record_count) for row in rows}


def fingerprints(paths):
    hashes = {}
    for uri in paths:
        path = Path(unquote(urlsplit(uri).path))
        hashes[uri] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


def read_orders(spark, snapshot_id=None, *, filtered=False):
    version = f" VERSION AS OF {snapshot_id}" if snapshot_id is not None else ""
    predicate = f" WHERE event_date = DATE '{FILTER_DATE}'" if filtered else ""
    query = f"SELECT order_id, event_date, amount_minor FROM {TABLE}{version}{predicate}"
    return [tuple(row) for row in spark.sql(query + " ORDER BY order_id").collect()]


def summary(rows):
    return {
        "order_ids": [order_id for order_id, _, _ in rows],
        "orders": len(rows),
        "amount_minor": sum(amount for _, _, amount in rows),
    }


def verify(spark):
    spark.sql("CREATE NAMESPACE lake.demo")
    spark.sql(f"CREATE TABLE {TABLE} ({SCHEMA}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    append(spark, INITIAL)
    before = snapshots(spark)
    original_files = files(spark)
    if len(before) != 1 or not original_files or read_orders(spark) != INITIAL:
        raise RuntimeError("Iceberg did not commit the initial snapshot and rows")
    initial_id = next(iter(before))
    if before[initial_id] != (None, "append") or any(
        spec != 0 for spec, _ in original_files.values()
    ):
        raise RuntimeError("Iceberg initial rows did not use the unpartitioned specification")
    original_hashes = fingerprints(original_files)

    spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD days(event_date) AS order_day")
    if snapshots(spark) != before or files(spark) != original_files:
        raise RuntimeError("Evolving the Iceberg partition specification changed the data snapshot")

    append(spark, APPEND)
    after = snapshots(spark)
    final_files = files(spark)
    added = final_files.keys() - original_files.keys()
    if (
        len(after) != 2
        or not added
        or not original_files.items() <= final_files.items()
        or fingerprints(original_files) != original_hashes
    ):
        raise RuntimeError("Iceberg did not preserve the original data files across the append")
    current_id = next(iter(after.keys() - before.keys()))
    partitions = spark.sql(
        f"SELECT CAST(partition.order_day AS STRING) AS order_day FROM {TABLE}.files WHERE spec_id = 1"
    ).collect()
    new_days = sorted({row.order_day for row in partitions})
    if (
        after[current_id] != (initial_id, "append")
        or any(final_files[path][0] != 1 for path in added)
        or sum(final_files[path][1] for path in added) != len(APPEND)
        or new_days != ["2025-01-07", "2025-01-09"]
    ):
        raise RuntimeError("Iceberg appended data under an unexpected partition specification")

    original = read_orders(spark, initial_id)
    latest = read_orders(spark)
    previous_day = read_orders(spark, initial_id, filtered=True)
    current_day = read_orders(spark, filtered=True)
    if (
        original != INITIAL
        or latest != INITIAL + APPEND
        or previous_day != [INITIAL[0]]
        or current_day != [INITIAL[0], APPEND[0]]
    ):
        raise RuntimeError("Iceberg current or prior snapshot reads returned incorrect rows")

    return {
        "engine": spark.version,
        "master": spark.sparkContext.master,
        "scope": "synthetic orders in a temporary local Iceberg Hadoop catalog",
        "snapshots": {
            "initial": {"id": str(initial_id), **summary(original)},
            "current": {"id": str(current_id), "parent_id": str(initial_id), **summary(latest)},
        },
        "partition_evolution": {
            "snapshot_unchanged_after_ddl": True,
            "original_files_byte_identical": True,
            "original_files": len(original_files),
            "new_files": len(added),
            "original_spec_id": 0,
            "new_spec_id": 1,
            "new_partition_days": new_days,
        },
        "date_filter": {
            "date": str(FILTER_DATE),
            "initial": summary(previous_day),
            "current": summary(current_day),
        },
    }


def main():
    with TemporaryDirectory(prefix="scalelake-iceberg-") as scratch:
        spark = (
            SparkSession.builder.appName("ScaleLakeIcebergVerification")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lake.type", "hadoop")
            .config("spark.sql.catalog.lake.warehouse", (Path(scratch) / "warehouse").as_uri())
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            report = verify(spark)
            print("SCALELAKE_RESULT=" + json.dumps(report), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
