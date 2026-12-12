"""Verify Iceberg partition evolution, snapshots and targeted file compaction."""

import argparse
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
OTHER_DATE = date(2025, 1, 8)
COMPACTION_ORDERS = [(300 + offset, FILTER_DATE, 100 + 25 * offset) for offset in range(1, 7)]
COMPACTION_ORDERS.extend([(307, OTHER_DATE, 500), (308, OTHER_DATE, 275)])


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


def partition_files(spark, day):
    rows = spark.sql(
        f"SELECT file_path, file_size_in_bytes FROM {TABLE}.files "
        f"WHERE partition.order_day = DATE '{day}'"
    ).collect()
    return {row.file_path: row.file_size_in_bytes for row in rows}


def rewrite_target_partition(spark):
    return (
        spark.sql(f"""
        CALL lake.system.rewrite_data_files(
            table => 'demo.orders',
            strategy => 'binpack',
            options => map(
                'min-input-files', '2',
                'target-file-size-bytes', '16777216',
                'partial-progress.enabled', 'false'
            ),
            where => "event_date = DATE '{FILTER_DATE}'"
        )
        """)
        .first()
        .asDict()
    )


def verify_compaction(spark):
    spark.sql("CREATE NAMESPACE lake.demo")
    spark.sql(f"CREATE TABLE {TABLE} ({SCHEMA}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD days(event_date) AS order_day")
    for order in COMPACTION_ORDERS:
        append(spark, [order])
    prior_id = spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'").first()[0]
    before_history = snapshots(spark)
    before = partition_files(spark, FILTER_DATE)
    outside = partition_files(spark, OTHER_DATE)
    outside_hashes = fingerprints(outside)
    target_orders = COMPACTION_ORDERS[:6]
    if len(before) != 6 or len(outside) != 2 or read_orders(spark) != COMPACTION_ORDERS:
        raise RuntimeError("Iceberg did not create the expected small-file fixture")

    rewrite = rewrite_target_partition(spark)
    after = partition_files(spark, FILTER_DATE)
    after_history = snapshots(spark)
    new_ids = after_history.keys() - before_history.keys()
    if (
        len(new_ids) != 1
        or len(after) != 1
        or not before.keys().isdisjoint(after)
        or rewrite["rewritten_data_files_count"] != len(before)
        or rewrite["added_data_files_count"] != len(after)
        or partition_files(spark, OTHER_DATE) != outside
        or fingerprints(outside) != outside_hashes
    ):
        raise RuntimeError("Iceberg rewrite did not compact only the target partition")
    current_id = next(iter(new_ids))
    latest = read_orders(spark)
    historical = read_orders(spark, prior_id)
    day_orders = read_orders(spark, filtered=True)
    if (
        after_history[current_id] != (prior_id, "replace")
        or latest != COMPACTION_ORDERS
        or historical != latest
        or day_orders != target_orders
    ):
        raise RuntimeError("Iceberg compaction changed query results or historical data")

    retry = rewrite_target_partition(spark)
    if (
        retry["rewritten_data_files_count"]
        or retry["added_data_files_count"]
        or snapshots(spark) != after_history
        or partition_files(spark, FILTER_DATE) != after
        or partition_files(spark, OTHER_DATE) != outside
    ):
        raise RuntimeError("Repeating Iceberg compaction changed an already compacted table")
    return {
        "engine": spark.version,
        "master": spark.sparkContext.master,
        "scope": "synthetic orders in a temporary local Iceberg Hadoop catalog",
        "target_date": str(FILTER_DATE),
        "target_partition": {
            "files_before": len(before),
            "files_after": len(after),
            "file_bytes_before": sum(before.values()),
            "file_bytes_after": sum(after.values()),
            **summary(day_orders),
        },
        "other_partition": {
            "date": str(OTHER_DATE),
            "files": len(outside),
            "files_byte_identical": True,
        },
        "snapshots": {
            "before": {"id": str(prior_id), **summary(historical)},
            "after": {"id": str(current_id), "parent_id": str(prior_id), **summary(latest)},
        },
        "rewrite": rewrite,
        "retry": {"rewritten_files": 0, "snapshot_unchanged": True},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=("evolution", "compaction"), default="evolution")
    args = parser.parse_args()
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
            report = verify_compaction(spark) if args.scenario == "compaction" else verify(spark)
            print("SCALELAKE_RESULT=" + json.dumps(report), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
