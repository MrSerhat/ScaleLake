"""Run the actual Parquet comparison inside the pinned PySpark image."""

import argparse
import json
import statistics
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from scalelake.fixture import QUERY_DATE, write_orders

SCHEMA = "order_id LONG, event_date DATE, amount_minor LONG"


def scan_metrics(plan):
    """Read selected file metrics from the physical scan after the action."""
    scans = []

    def visit(node):
        metrics = node.metrics()
        if metrics.contains("numFiles") and metrics.contains("filesSize"):
            scans.append(
                {
                    "selected_files": metrics.apply("numFiles").value(),
                    "selected_file_bytes": metrics.apply("filesSize").value(),
                }
            )
        children = node.children().iterator()
        while children.hasNext():
            visit(children.next())

    visit(plan)
    if len(scans) != 1 or scans[0]["selected_files"] < 1:
        raise RuntimeError(f"Expected one completed Parquet scan, observed {scans}")
    return scans[0]


def aggregate(frame):
    return frame.agg(F.count("*").alias("orders"), F.sum("amount_minor").alias("amount_minor"))


def build_layouts(spark, root, expected):
    source = spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(str(root / "orders.jsonl"))
    flat, partitioned = root / "flat", root / "partitioned"
    source.repartition(4, "order_id").write.parquet(str(flat))
    source.repartition(4, "event_date").write.partitionBy("event_date").parquet(str(partitioned))
    layouts = {}
    for name, path in (("flat", flat), ("date_partitioned", partitioned)):
        frame = spark.read.parquet(str(path))
        totals = (
            frame.groupBy("event_date")
            .agg(F.count("*").alias("orders"), F.sum("amount_minor").alias("amount_minor"))
            .collect()
        )
        actual = {
            row.event_date.isoformat(): {"orders": row.orders, "amount_minor": row.amount_minor}
            for row in totals
        }
        if actual != expected:
            raise RuntimeError(f"{name} has daily totals that differ from the source fixture")
        layouts[name] = frame
    return layouts


def compare(spark, scratch, rows, repeats):
    expected, source = write_orders(scratch / "orders.jsonl", rows)
    layouts = build_layouts(spark, scratch, expected)
    runs = {name: [] for name in layouts}
    plans = {}
    for trial in range(repeats + 1):
        # First pair warms both query paths. Later pairs alternate the starting layout.
        names = tuple(layouts) if trial % 2 == 0 else tuple(reversed(layouts))
        scans = {}
        for name in names:
            query = aggregate(
                layouts[name].where(F.col("event_date") == F.lit(QUERY_DATE).cast("date"))
            )
            start = time.perf_counter()
            row = query.collect()[0].asDict()
            seconds = round(time.perf_counter() - start, 6)
            if row != expected[QUERY_DATE]:
                raise RuntimeError(f"{name} produced incorrect results for {QUERY_DATE}")
            plan = query._jdf.queryExecution().executedPlan()
            scans[name] = scan_metrics(plan)
            if trial:
                runs[name].append({"seconds": seconds, **scans[name]})
                plans[name] = plan.toString().replace(str(scratch), "<scratch>")
        if scans["date_partitioned"]["selected_files"] != 1 or scans["flat"]["selected_files"] <= 1:
            raise RuntimeError(f"Expected single-date pruning to one file, observed {scans}")

    return {
        "engine": spark.version,
        "master": spark.sparkContext.master,
        "dataset": source,
        "filter_date": QUERY_DATE,
        "daily_totals_verified": len(expected),
        "query_result": expected[QUERY_DATE],
        "warmup_pairs": 1,
        "repeats": repeats,
        "runs": runs,
        "physical_plans": plans,
        "medians_seconds": {
            name: statistics.median(run["seconds"] for run in samples)
            for name, samples in runs.items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--repeats", type=int, required=True)
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("ScaleLakeParquetLayout")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="scalelake-") as scratch:
            report = compare(spark, Path(scratch), args.rows, args.repeats)
        print("SCALELAKE_RESULT=" + json.dumps(report), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
