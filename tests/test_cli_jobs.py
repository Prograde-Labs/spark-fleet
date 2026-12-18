"""Tests for controller job commands."""

from __future__ import annotations

import json

import httpx
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_JOB


def test_jobs_list_renders_rows(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "jobs": [
                    {
                        "id": "job-1",
                        "kind": "deployment.load",
                        "status": "running",
                        "deployment_id": "dep-1",
                        "created_at": 1.0,
                    }
                ]
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["jobs", "list"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "job-1" in out
    assert "running" in out


def test_jobs_show_prints_job_and_events(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "job": {"id": "job-1", "status": "failed", "error": "boom"},
                "events": [
                    {"id": 1, "ts": 1.0, "level": "error", "phase": "load", "message": "boom"}
                ],
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["jobs", "show", "job-1"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "boom" in out


def test_jobs_wait_prints_new_events_and_succeeds(tmp_path, capsys):
    state = {"calls": 0}

    def handler(request):
        state["calls"] += 1
        if state["calls"] == 1:
            return httpx.Response(
                200,
                json={
                    "job": {"id": "job-1", "status": "running"},
                    "events": [
                        {"id": 1, "ts": 1.0, "level": "info", "phase": "load", "message": "start"}
                    ],
                },
            )
        return httpx.Response(
            200,
            json={
                "job": {"id": "job-1", "status": "succeeded"},
                "events": [
                    {"id": 1, "ts": 1.0, "level": "info", "phase": "load", "message": "start"},
                    {"id": 2, "ts": 2.0, "level": "info", "phase": "load", "message": "done"},
                ],
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["jobs", "wait", "job-1"])

    assert args.func(cli, args) == 0
    captured = capsys.readouterr()
    assert "start" in captured.err
    assert "done" in captured.err
    assert "succeeded" in captured.out


def test_jobs_wait_json_prints_full_controller_payload(tmp_path, capsys):
    payload = {
        "job": {"id": "job-1", "status": "succeeded"},
        "events": [
            {"id": 1, "ts": 1.0, "level": "info", "phase": "load", "message": "done"}
        ],
    }

    def handler(request):
        return httpx.Response(200, json=payload)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "jobs", "wait", "job-1"])

    assert args.func(cli, args) == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out) == payload
    assert "done" in captured.err


def test_jobs_wait_failure_exits_five(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={"job": {"id": "job-1", "status": "failed"}, "events": []},
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["jobs", "wait", "job-1"])

    assert args.func(cli, args) == EXIT_JOB


def test_jobs_cancel_posts(tmp_path, capsys):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        return httpx.Response(200, json={"cancelled": True})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["jobs", "cancel", "job-1"])

    assert args.func(cli, args) == 0
    assert seen["method"] == "POST"
    assert "cancelled" in capsys.readouterr().out
