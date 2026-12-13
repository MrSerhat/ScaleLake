"""Run a bounded Spark and HDFS cluster on its own internal Docker network."""

import json
import os
import platform
import re
import subprocess
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

PROJECT = Path(__file__).resolve().parents[1]
SERVICES = ("namenode", "datanode-a", "datanode-b", "spark-master", "worker-a", "worker-b")


def wait_for_hdfs(compose, expected):
    deadline = monotonic() + 100
    last = ""
    while monotonic() < deadline:
        try:
            last = compose(
                "exec", "-T", "namenode", "hdfs", "dfsadmin", "-report", "-live", timeout=14
            )
            if f"Live datanodes ({expected}):" in last:
                safe_mode = compose(
                    "exec", "-T", "namenode", "hdfs", "dfsadmin", "-safemode", "get", timeout=14
                )
                if "Safe mode is OFF" in safe_mode:
                    return
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            last = str(error)
        sleep(2)
    raise RuntimeError(f"HDFS did not reach {expected} live DataNodes\n{last[-2800:]}")


def blocks(compose, replicas):
    report = compose(
        "exec",
        "-T",
        "namenode",
        "hdfs",
        "fsck",
        "/scalelake",
        "-files",
        "-blocks",
        "-locations",
        timeout=60,
    )
    live = [int(value) for value in re.findall(r"\bLive_repl=(\d+)\b", report)]
    if not live or set(live) != {replicas} or "Status: HEALTHY" not in report:
        raise RuntimeError(f"Unexpected HDFS block replication\n{report[-3500:]}")
    return len(live)


def execute_spark(compose, phase, rows):
    output = compose(
        "run",
        "--rm",
        "--no-deps",
        "--use-aliases",
        "driver",
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--driver-memory",
        "768m",
        "--executor-memory",
        "512m",
        "--executor-cores",
        "1",
        "--conf",
        "spark.cores.max=2",
        "--conf",
        "spark.driver.host=driver",
        "--conf",
        "spark.driver.bindAddress=0.0.0.0",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.sql.shuffle.partitions=4",
        "--conf",
        "spark.sql.adaptive.enabled=false",
        "--conf",
        "spark.scheduler.barrier.maxConcurrentTasksCheck.interval=2s",
        "--conf",
        "spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures=30",
        "--conf",
        "spark.hadoop.dfs.replication=2",
        "/project/scalelake/distributed_job.py",
        phase,
        str(rows),
        timeout=220,
    )
    for line in output.splitlines():
        if line.startswith("SCALELAKE_RESULT="):
            return json.loads(line.removeprefix("SCALELAKE_RESULT="))
    raise RuntimeError("Spark exited without a distributed result")


def verify_distributed(spark_image, rows):
    if not 140 <= rows <= 200_000:
        raise ValueError("Distributed runs require between 140 and 200000 rows")
    cluster = f"scalelake-dist-{uuid4().hex[:12]}"
    env = {**os.environ, "SCALELAKE_SPARK_IMAGE": spark_image}

    def compose(*args, timeout=60):
        result = subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(PROJECT / "cluster" / "compose.yaml"),
                "-p",
                cluster,
                *args,
            ],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            timeout=timeout,
            env=env,
        )
        if result.returncode:
            raise RuntimeError(
                f"Compose {args[0]} failed\n{result.stdout[-3000:]}\n{result.stderr[-6000:]}"
            )
        return result.stdout

    try:
        compose("up", "-d", *SERVICES, timeout=390)
        wait_for_hdfs(compose, 2)
        hadoop = compose("exec", "-T", "namenode", "hadoop", "version").splitlines()[0]
        initial = execute_spark(compose, "write", rows)
        count = blocks(compose, 2)
        compose("stop", "--timeout", "5", "datanode-b")
        wait_for_hdfs(compose, 1)
        if blocks(compose, 1) != count:
            raise RuntimeError(
                "The same HDFS blocks must remain readable after losing one DataNode"
            )
        recovered = execute_spark(compose, "read", rows)
        if (
            recovered["daily_totals"] != initial["daily_totals"]
            or recovered["dataset"] != initial["dataset"]
        ):
            raise RuntimeError("The surviving replica produced different results")
    finally:
        compose("down", "--volumes", "--remove-orphans", "--timeout", "8", timeout=125)
        if compose("ps", "--all", "--quiet").strip():
            raise RuntimeError("Temporary cluster containers still exist")

    return {
        "scope": "single Docker host, two Spark worker containers and two replicated HDFS DataNodes",
        "environment": {"host": platform.system(), "spark": initial["engine"], "hadoop": hadoop},
        "dataset": initial["dataset"],
        "executors": initial["executors"],
        "live_datanodes_before": 2,
        "live_datanodes_after": 1,
        "hdfs_blocks_verified": count,
        "daily_totals": initial["daily_totals"],
        "write_and_query_seconds": initial["seconds"],
        "read_after_loss_seconds": recovered["seconds"],
        "recovery_totals_match": True,
        "cluster_removed": True,
    }
