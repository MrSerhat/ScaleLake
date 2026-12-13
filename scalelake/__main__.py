"""Run ScaleLake experiments in an isolated Spark container."""

import argparse
import json
import platform
import subprocess
import tempfile
from functools import partial
from pathlib import Path
from uuid import uuid4

from scalelake.delta_runtime import DELTA_VERSION, prepare_delta_jars
from scalelake.distributed import verify_distributed
from scalelake.maven import prepare_jar

PROJECT = Path(__file__).resolve().parents[1]
SPARK_IMAGE = (
    "apache/spark:3.5.6-python3@sha256:"
    "599722640c8a42ff5ecca329a3faa5371b3bd5c752b320776d5cdd1eed3441ac"
)
RESULT = "SCALELAKE_RESULT="
ICEBERG_VERSION = "1.10.2"
ICEBERG_JAR_SHA256 = "c562d482dcd16b666e808b755469fbc4b2604284b41622c9d87e2c02b7cc6c5f"


def spark_submit(script, *, arguments=(), jars=()):
    name = f"scalelake-{uuid4().hex}"
    args = [
        "docker",
        "run",
        "--rm",
        "--name",
        name,
        "--platform",
        "linux/amd64",
        "--network",
        "none",
        "--cpus",
        "2",
        "--memory",
        "2560m",
        "-e",
        "SPARK_LOCAL_IP=127.0.0.1",
        "-e",
        "PYTHONPATH=/project",
        "--mount",
        f"type=bind,source={PROJECT / 'scalelake'},target=/project/scalelake,readonly",
    ]
    for jar in jars:
        args.extend(["--mount", f"type=bind,source={jar},target=/jars/{jar.name},readonly"])
    args.extend(
        [
            SPARK_IMAGE,
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            "--driver-memory",
            "1g",
        ]
    )
    if jars:
        args.extend(["--jars", ",".join(f"/jars/{jar.name}" for jar in jars)])
    args.extend([f"/project/scalelake/{script}", *arguments])
    try:
        result = subprocess.run(
            args, capture_output=True, encoding="utf-8", errors="replace", timeout=420, check=False
        )
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        subprocess.run(
            ["docker", "rm", "--force", name], capture_output=True, timeout=15, check=False
        )
        raise
    if result.returncode:
        raise RuntimeError(
            f"Spark container exited {result.returncode}\n"
            f"{result.stderr[-4000:]}\n{result.stdout[-3000:]}"
        )
    for line in result.stdout.splitlines():
        if line.startswith(RESULT):
            return {
                **json.loads(line.removeprefix(RESULT)),
                "image": SPARK_IMAGE,
                "host": platform.platform(),
            }
    raise RuntimeError("Spark exited without experiment evidence")


def run_spark(rows, repeats):
    return spark_submit("spark_job.py", arguments=("--rows", str(rows), "--repeats", str(repeats)))


def run_delta():
    jars = prepare_delta_jars(PROJECT / "artifacts" / "delta-jars")
    return {**spark_submit("delta_job.py", jars=jars), "delta": DELTA_VERSION}


def run_iceberg(scenario="evolution"):
    jar = prepare_jar(
        PROJECT / "artifacts" / "iceberg-jars",
        group="org.apache.iceberg",
        artifact="iceberg-spark-runtime-3.5_2.12",
        version=ICEBERG_VERSION,
        sha256=ICEBERG_JAR_SHA256,
        max_bytes=64 * 1024 * 1024,
    )
    report = spark_submit("iceberg_job.py", arguments=("--scenario", scenario), jars=(jar,))
    return {**report, "iceberg": ICEBERG_VERSION}


def write_report(output, report):
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as staging:
        temporary = Path(staging) / output.name
        temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        temporary.replace(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    benchmark = commands.add_parser("benchmark", help="Run the real Parquet comparison")
    benchmark.add_argument("--rows", type=int, default=200_000)
    benchmark.add_argument("--repeats", type=int, default=3)
    benchmark.add_argument("--output", type=Path, default=Path("artifacts/parquet-benchmark.json"))
    delta = commands.add_parser("delta", help="Verify Delta writes, replay and time travel")
    delta.add_argument("--output", type=Path, default=Path("artifacts/delta-verification.json"))
    delta.set_defaults(run=run_delta)
    iceberg = commands.add_parser("iceberg", help="Verify Iceberg partition evolution")
    iceberg.add_argument("--output", type=Path, default=Path("artifacts/iceberg-verification.json"))
    iceberg.set_defaults(run=run_iceberg)
    compact = commands.add_parser("iceberg-compact", help="Verify targeted Iceberg file compaction")
    compact.add_argument("--output", type=Path, default=Path("artifacts/iceberg-compaction.json"))
    compact.set_defaults(run=partial(run_iceberg, "compaction"))
    maintenance = commands.add_parser(
        "iceberg-maintenance", help="Verify Iceberg retention and cleanup"
    )
    maintenance.add_argument(
        "--output", type=Path, default=Path("artifacts/iceberg-maintenance.json")
    )
    maintenance.set_defaults(run=partial(run_iceberg, "maintenance"))
    distributed = commands.add_parser(
        "distributed", help="Verify two Spark workers and replicated HDFS"
    )
    distributed.add_argument("--rows", type=int, default=14_000)
    distributed.add_argument(
        "--output", type=Path, default=Path("artifacts/distributed-verification.json")
    )
    args = parser.parse_args()
    if args.command == "benchmark" and (
        not 140 <= args.rows <= 500_000 or not 1 <= args.repeats <= 8
    ):
        benchmark.error("Use 140–500000 rows and 1–8 repetitions")
    try:
        if args.command == "benchmark":
            report = run_spark(args.rows, args.repeats)
        elif args.command == "distributed":
            report = verify_distributed(SPARK_IMAGE, args.rows)
        else:
            report = args.run()
        write_report(args.output, report)
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"{error}\n")
    print(f"ScaleLake {args.command} evidence: {args.output}")


if __name__ == "__main__":
    main()
