"""Verify Delta table history, schema enforcement and exactly-once batch retry."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

SCHEMA = "order_id LONG, amount_minor LONG"
APP_ID = "scalelake-order-load"
INITIAL = [(101, 650), (102, 250)]
APPEND = [(103, 475)]
RECOVERY = [(104, 125)]


def append(spark, table, rows, batch_id, schema=SCHEMA):
    (
        spark.createDataFrame(rows, schema)
        .write.format("delta")
        .mode("append")
        .option("txnAppId", APP_ID)
        .option("txnVersion", batch_id)
        .save(str(table))
    )


def snapshot(spark, table, version=None):
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return [
        (row.order_id, row.amount_minor)
        for row in reader.load(str(table)).orderBy("order_id").collect()
    ]


def history(spark, table):
    return [
        {"version": row.version, "operation": row.operation}
        for row in spark.sql(f"DESCRIBE HISTORY delta.`{table}`")
        .select("version", "operation")
        .orderBy("version")
        .collect()
    ]


def summary(rows):
    return {
        "order_ids": [order_id for order_id, _ in rows],
        "orders": len(rows),
        "amount_minor": sum(amount for _, amount in rows),
    }


def verify(spark, table):
    append(spark, table, INITIAL, 0)
    append(spark, table, APPEND, 1)
    expected = INITIAL + APPEND
    before_failure = history(spark, table)
    if [item["version"] for item in before_failure] != [0, 1] or snapshot(spark, table) != expected:
        raise RuntimeError("Delta did not commit the expected initial and append versions")

    append(spark, table, APPEND, 1)
    if history(spark, table) != before_failure or snapshot(spark, table) != expected:
        raise RuntimeError("Retrying committed batch 1 changed the Delta table")

    try:
        append(spark, table, [(104, "bad")], 2, schema="order_id LONG, amount_minor STRING")
    except AnalysisException as error:
        error_class = error.getErrorClass()
        if error_class != "DELTA_FAILED_TO_MERGE_FIELDS":
            raise
    else:
        raise RuntimeError("Delta accepted the incompatible amount type")
    if history(spark, table) != before_failure or snapshot(spark, table) != expected:
        raise RuntimeError("The rejected schema changed committed history or rows")

    append(spark, table, RECOVERY, 2)
    observed = history(spark, table)
    original = snapshot(spark, table, version=0)
    previous = snapshot(spark, table, version=1)
    latest = snapshot(spark, table)
    if (
        [item["version"] for item in observed] != [0, 1, 2]
        or original != INITIAL
        or previous != expected
        or latest != expected + RECOVERY
    ):
        raise RuntimeError("Delta recovery or historical snapshots did not match expected rows")
    return {
        "engine": spark.version,
        "master": spark.sparkContext.master,
        "scope": "synthetic orders on a temporary local Delta table",
        "history": observed,
        "snapshots": {"0": summary(original), "1": summary(previous), "2": summary(latest)},
        "retry": {"app_id": APP_ID, "batch_id": 1, "committed_version_unchanged": True},
        "schema_rejection": {
            "error_class": error_class,
            "committed_version_unchanged": True,
            "corrected_batch_id": 2,
            "recovered_version": 2,
        },
    }


def main():
    spark = (
        SparkSession.builder.appName("ScaleLakeDeltaVerification")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="scalelake-delta-") as scratch:
            report = verify(spark, Path(scratch) / "orders")
        print("SCALELAKE_RESULT=" + json.dumps(report), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
