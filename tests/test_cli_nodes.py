"""Tests for node, container, one-shot job, and run commands."""

from __future__ import annotations

import json

import httpx
import pytest
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_JOB, EXIT_USAGE, CliError


def test_nodes_list_renders_table(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "nodes": [
                    {
                        "id": "spark-01",
                        "display_name": "spark-01",
                        "lan_ip": "192.0.2.1",
                        "fabric_ip": "198.51.100.1",
                        "enabled": True,
                        "last_seen_at": None,
                    }
                ]
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["nodes", "list"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "spark-01" in out
    assert "192.0.2.1" in out


def test_nodes_add_posts_camel_case_body(tmp_path):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"id": "spark-01"})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        [
            "nodes", "add", "--id", "spark-01", "--display-name", "Spark 01",
            "--lan-ip", "192.0.2.1", "--fabric-ip", "198.51.100.1",
            "--agent-url", "http://192.0.2.1:8092",
        ]
    )

    assert args.func(cli, args) == 0
    assert seen["method"] == "POST"
    assert seen["body"] == {
        "id": "spark-01",
        "displayName": "Spark 01",
        "lanIp": "192.0.2.1",
        "fabricIp": "198.51.100.1",
        "agentUrl": "http://192.0.2.1:8092",
        "enabled": True,
    }


def test_nodes_update_sends_only_requested_fields(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"id": "spark-01"})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["nodes", "update", "spark-01", "--disable"])

    assert args.func(cli, args) == 0
    assert seen["body"] == {"enabled": False}


def test_nodes_remove_requires_confirmation(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"deleted": "spark-01"})

    cli = make_cli(handler, tmp_path, json_mode=True, yes=False)
    args = build_parser().parse_args(["--json", "nodes", "remove", "spark-01"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_nodes_remove_with_yes_deletes(tmp_path, capsys):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        return httpx.Response(200, json={"deleted": "spark-01"})

    cli = make_cli(handler, tmp_path, yes=True)
    args = build_parser().parse_args(["nodes", "remove", "spark-01"])

    assert args.func(cli, args) == 0
    assert seen["method"] == "DELETE"
    assert "spark-01" in capsys.readouterr().out


def test_nodes_logs_prints_text(tmp_path, capsys):
    def handler(request):
        return httpx.Response(200, json={"logs": "line one\nline two\n"})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["nodes", "logs", "spark-01", "abc"])

    assert args.func(cli, args) == 0
    assert capsys.readouterr().out == "line one\nline two\n"


def test_run_posts_argv_and_waits(tmp_path, capsys):
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path, request.content))
        if request.method == "POST":
            return httpx.Response(200, json={"node_id": "spark-01", "job_id": "job-1"})
        return httpx.Response(
            200,
            json={
                "node_id": "spark-01",
                "job": {
                    "job_id": "job-1",
                    "state": "succeeded",
                    "exit_code": 0,
                    "logs": "hello\n",
                },
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["run", "spark-01", "--image", "alpine", "--wait", "--", "echo", "hello", "--wait"]
    )

    assert args.func(cli, args) == 0
    assert calls[0][1] == "/api/nodes/spark-01/jobs"
    body = json.loads(calls[0][2])
    assert body["command"] == ["echo", "hello", "--wait"]
    assert body["image"] == "alpine"
    out = capsys.readouterr().out
    assert "exit_code: 0" in out
    assert "hello" in out


def test_run_requires_argv_separator():
    with pytest.raises(SystemExit) as excinfo:
        build_parser().parse_args(["run", "spark-01", "--image", "alpine", "echo"])
    assert excinfo.value.code == EXIT_USAGE


def test_run_wait_json_preserves_job_response(tmp_path, capsys):
    payload = {
        "node_id": "spark-01",
        "job": {"job_id": "job-1", "state": "succeeded", "exit_code": 0, "logs": ""},
        "extra": "controller metadata",
    }

    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"node_id": "spark-01", "job_id": "job-1"})
        return httpx.Response(200, json=payload)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(
        ["--json", "run", "spark-01", "--image", "alpine", "--wait", "--", "echo"]
    )

    assert args.func(cli, args) == 0
    assert json.loads(capsys.readouterr().out) == payload


def test_nodes_show_json_preserves_controller_response(tmp_path, capsys):
    payload = {"nodes": [{"id": "spark-01"}, {"id": "spark-02"}]}

    def handler(request):
        return httpx.Response(200, json=payload)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "nodes", "show", "spark-01"])

    assert args.func(cli, args) == 0
    assert json.loads(capsys.readouterr().out) == payload


def test_run_without_wait_prints_job_id(tmp_path, capsys):
    def handler(request):
        return httpx.Response(200, json={"node_id": "spark-01", "job_id": "job-1"})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["run", "spark-01", "--image", "alpine", "--", "echo", "hello"]
    )

    assert args.func(cli, args) == 0
    assert capsys.readouterr().out.strip() == "job-1"


def test_run_failure_exits_five(tmp_path, capsys):
    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"node_id": "spark-01", "job_id": "job-1"})
        return httpx.Response(
            200,
            json={
                "node_id": "spark-01",
                "job": {"job_id": "job-1", "state": "failed", "exit_code": 2, "logs": "bad\n"},
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["run", "spark-01", "--image", "alpine", "--wait", "--", "false"]
    )

    assert args.func(cli, args) == EXIT_JOB


def test_nodes_jobs_list_and_cancel(tmp_path, capsys):
    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"node_id": "spark-01", "cancelled": True})
        return httpx.Response(
            200,
            json={
                "node_id": "spark-01",
                "jobs": [{"job_id": "job-1", "state": "running", "exit_code": None}],
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["nodes", "jobs", "list", "spark-01"])
    assert args.func(cli, args) == 0
    assert "job-1" in capsys.readouterr().out

    args = build_parser().parse_args(["nodes", "jobs", "cancel", "spark-01", "job-1"])
    assert args.func(cli, args) == 0
    assert "cancelled" in capsys.readouterr().out
