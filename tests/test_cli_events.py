"""Tests for event streaming and import commands."""

from __future__ import annotations

import json

import httpx
import pytest
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_USAGE, CliError

SSE = (
    "event: job.phase\n"
    'data: {"phase":"load","message":"started"}\n'
    "\n"
    "event: node.health\n"
    'data: {"node_id":"spark-01"}\n'
    "\n"
)


def test_events_filters_and_limits_json(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200, text=SSE, headers={"content-type": "text/event-stream"}
        )

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "events", "--type", "job", "--limit", "1"])

    assert args.func(cli, args) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 1
    item = json.loads(lines[0])
    assert item["type"] == "job.phase"
    assert item["data"]["message"] == "started"
    assert isinstance(item["ts"], float)


def test_events_text_output(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200, text=SSE, headers={"content-type": "text/event-stream"}
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["events", "--limit", "1"])

    assert args.func(cli, args) == 0
    assert "job.phase" in capsys.readouterr().out


def test_import_plan_maps_sources(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "proposals": [{"name": "glm", "recipe": {}, "yaml": "", "diff": ""}],
                "skipped": [],
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["import", "plan", "--source", "spark-01=http://old:8091"]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {"sources": [{"nodeId": "spark-01", "url": "http://old:8091"}]}


def test_import_apply_requires_yes_and_sends_confirm(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"created": ["glm"]})

    cli = make_cli(handler, tmp_path, yes=True)
    args = build_parser().parse_args(
        ["import", "apply", "--source", "spark-01=http://old:8091"]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {
        "sources": [{"nodeId": "spark-01", "url": "http://old:8091"}],
        "confirm": True,
    }


def test_import_apply_requires_yes_without_tty(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"created": []})

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(
        ["--json", "import", "apply", "--source", "spark-01=http://old:8091"]
    )

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_import_bad_source_is_usage_error(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"proposals": [], "skipped": []})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["import", "plan", "--source", "bad"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE
