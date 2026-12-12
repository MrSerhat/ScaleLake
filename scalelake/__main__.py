"""Benchmark flat and date-partitioned Parquet in an isolated Spark container."""

import argparse
import json
import platform
import subprocess
import tempfile
from pathlib import Path
from uuid import uuid4

PROJECT = Path(__file__).resolve().parents[1]
SPARK_IMAGE = (
    "apache/spark:3.5.6-python3@sha256:"
    "599722640c8a42ff5ecca329a3faa5371b3bd5c752b320776d5cdd1eed3441ac"
)
RESULT = "SCALELAKE_RESULT="


def run_spark(rows, repeats):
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
        SPARK_IMAGE,
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[2]",
        "--driver-memory",
        "1g",
        "/project/scalelake/spark_job.py",
        "--rows",
        str(rows),
        "--repeats",
        str(repeats),
    ]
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
        raise RuntimeError(f"Spark container exited {result.returncode}\n{result.stderr[-5000:]}")
    for line in result.stdout.splitlines():
        if line.startswith(RESULT):
            return {
                **json.loads(line.removeprefix(RESULT)),
                "image": SPARK_IMAGE,
                "host": platform.platform(),
            }
    raise RuntimeError("Spark exited without benchmark evidence")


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
    args = parser.parse_args()
    if not 140 <= args.rows <= 500_000 or not 1 <= args.repeats <= 8:
        benchmark.error("Use 140–500000 rows and 1–8 repetitions")
    try:
        report = run_spark(args.rows, args.repeats)
        write_report(args.output, report)
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"{error}\n")
    print(f"ScaleLake benchmark evidence: {args.output}")


if __name__ == "__main__":
    main()
