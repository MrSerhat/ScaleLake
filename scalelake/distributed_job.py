"""Exercise PySpark workers against the disposable replicated HDFS namespace."""

import argparse
import json
import socket
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from scalelake.fixture import write_orders

SOURCE = "hdfs://namenode:8020/scalelake/orders.jsonl"
PARQUET = "hdfs://namenode:8020/scalelake/partitioned"
SCHEMA = "order_id LONG, event_date DATE, amount_minor LONG"


def executor_host(_partition):
    return iter([socket.gethostname()])


def totals(frame):
    rows = (
        frame.groupBy("event_date")
        .agg(F.count("*").alias("orders"), F.sum("amount_minor").alias("amount_minor"))
        .collect()
    )
    return {
        row.event_date.isoformat(): {"orders": row.orders, "amount_minor": row.amount_minor}
        for row in rows
    }


def task(spark, phase, rows):
    context = spark.sparkContext
    if context.master != "spark://spark-master:7077":
        raise RuntimeError("The driver must use the isolated Spark master")
    executors = sorted(
        context.parallelize(range(2), 2).barrier().mapPartitions(executor_host).collect()
    )
    if executors != ["worker-a", "worker-b"]:
        raise RuntimeError(f"Two separate executors were required: {executors}")
    with TemporaryDirectory(prefix="scalelake-source-") as scratch:
        local = Path(scratch) / "orders.jsonl"
        expected, fixture = write_orders(local, rows)
        start = perf_counter()
        if phase == "write":
            jvm = context._jvm
            hdfs = jvm.org.apache.hadoop.fs.FileSystem.get(
                jvm.java.net.URI.create(SOURCE), context._jsc.hadoopConfiguration()
            )
            path = jvm.org.apache.hadoop.fs.Path
            hdfs.mkdirs(path("/scalelake"))
            hdfs.copyFromLocalFile(path(str(local)), path(SOURCE))
            source = spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(SOURCE)
            source.repartition(4, "event_date").write.partitionBy("event_date").parquet(PARQUET)
        actual = totals(spark.read.parquet(PARQUET))
        seconds = round(perf_counter() - start, 6)
    if actual != expected:
        raise RuntimeError("Distributed daily totals differ from the independent source totals")
    return {
        "phase": phase,
        "engine": spark.version,
        "executors": executors,
        "dataset": fixture,
        "daily_totals": actual,
        "seconds": seconds,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("write", "read"))
    parser.add_argument("rows", type=int)
    args = parser.parse_args()
    spark = SparkSession.builder.appName(f"ScaleLakeDistributed-{args.phase}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print("SCALELAKE_RESULT=" + json.dumps(task(spark, args.phase, args.rows)), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
