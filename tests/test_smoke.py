import hashlib
import json
import subprocess
import sys

import pytest

from scalelake import __main__ as cli
from scalelake.fixture import DAYS, QUERY_DATE, write_orders


def test_fixture_is_reproducible(tmp_path):
    first = tmp_path / "first.jsonl"
    second = tmp_path / "second.jsonl"
    totals, dataset = write_orders(first, 140)
    assert (totals, dataset) == write_orders(second, 140)
    assert first.read_bytes() == second.read_bytes()
    assert dataset["sha256"] == hashlib.sha256(first.read_bytes()).hexdigest()
    assert sum(total["orders"] for total in totals.values()) == 140
    assert len(totals) == len(DAYS) == 14
    assert totals[QUERY_DATE] == {"orders": 10, "amount_minor": 1690}
    records = [json.loads(line) for line in first.read_text().splitlines()]
    assert [row["order_id"] for row in records] == list(range(140))


def test_cli_publishes_complete_report(monkeypatch, tmp_path):
    output = tmp_path / "reports" / "result.json"
    monkeypatch.setattr(sys, "argv", ["scalelake", "benchmark", "--output", str(output)])
    monkeypatch.setattr(cli, "run_spark", lambda rows, repeats: {"rows": rows, "repeats": repeats})
    cli.main()
    assert json.loads(output.read_text()) == {"rows": 200_000, "repeats": 3}
    cli.main()
    assert list(output.parent.iterdir()) == [output]


@pytest.mark.parametrize(
    "command,scenario",
    [
        ("iceberg", "evolution"),
        ("iceberg-compact", "compaction"),
        ("iceberg-maintenance", "maintenance"),
    ],
)
def test_iceberg_commands_select_the_expected_scenario(monkeypatch, tmp_path, command, scenario):
    output = tmp_path / "result.json"
    monkeypatch.setattr(sys, "argv", ["scalelake", command, "--output", str(output)])
    monkeypatch.setattr(cli, "run_iceberg", lambda scenario="evolution": {"scenario": scenario})
    cli.main()
    assert json.loads(output.read_text()) == {"scenario": scenario}


def test_failed_container_preserves_previous_report(monkeypatch, tmp_path):
    output = tmp_path / "result.json"
    output.write_text('{"previous": true}')
    monkeypatch.setattr(sys, "argv", ["scalelake", "benchmark", "--output", str(output)])

    def failed_run(args, **kwargs):
        return subprocess.CompletedProcess(args, 1, "", "synthetic Spark failure")

    monkeypatch.setattr(cli.subprocess, "run", failed_run)
    with pytest.raises(SystemExit, match="1"):
        cli.main()
    assert json.loads(output.read_text()) == {"previous": True}


@pytest.mark.parametrize("flag,value", [("--rows", "139"), ("--repeats", "9")])
def test_invalid_workload_fails_before_launch(monkeypatch, flag, value):
    monkeypatch.setattr(sys, "argv", ["scalelake", "benchmark", flag, value])

    def unexpected_run(*args):
        pytest.fail("Spark launched for an invalid workload")

    monkeypatch.setattr(cli, "run_spark", unexpected_run)
    with pytest.raises(SystemExit, match="2"):
        cli.main()
