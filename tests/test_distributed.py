import json
import subprocess
import sys

import pytest

from scalelake import __main__ as cli
from scalelake import distributed


def test_recovery_refuses_missing_hdfs_replica():
    def fake_fsck(*_args, **_kwargs):
        return "Status: HEALTHY\n0. block Live_repl=2\n1. block Live_repl=1"

    with pytest.raises(RuntimeError, match="Unexpected HDFS block replication"):
        distributed.blocks(fake_fsck, 2)


def test_cluster_cleanup_is_requested_after_failed_start(monkeypatch):
    commands = []

    def compose(args, **_kwargs):
        commands.append(args)
        return subprocess.CompletedProcess(args, 1 if args[6] == "up" else 0, "", "")

    monkeypatch.setattr(distributed.subprocess, "run", compose)
    with pytest.raises(RuntimeError, match="Compose up failed"):
        distributed.verify_distributed(cli.SPARK_IMAGE, 140)
    assert [command[6] for command in commands] == ["up", "down", "ps"]
    assert len({command[5] for command in commands}) == 1


def test_cli_writes_distributed_report(monkeypatch, tmp_path):
    output = tmp_path / "distributed.json"
    monkeypatch.setattr(
        sys, "argv", ["scalelake", "distributed", "--rows", "280", "--output", str(output)]
    )
    monkeypatch.setattr(
        cli, "verify_distributed", lambda image, rows: {"rows": rows, "image": image}
    )
    cli.main()
    assert json.loads(output.read_text()) == {"rows": 280, "image": cli.SPARK_IMAGE}
