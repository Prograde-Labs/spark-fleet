"""Tests for deployment commands."""

from __future__ import annotations

import json
import sys
from io import BytesIO, TextIOWrapper

import httpx
import pytest
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_ERROR, EXIT_JOB, EXIT_USAGE, CliError


def test_deployments_list_renders_rows(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "deployments": [
                    {
                        "deployment": {
                            "id": "dep-1",
                            "name": "glm",
                            "recipe_name": "glm",
                            "status": "loaded",
                            "is_primary": 1,
                        },
                        "roles": [],
                        "stale": False,
                    }
                ]
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deployments", "list"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "dep-1" in out
    assert "loaded" in out


def test_deployments_create_posts_recipe(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200, json={"deployment": {"id": "dep-1", "name": "glm"}, "roles": [], "stale": False}
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["deployments", "create", "--recipe", "glm", "--name", "glm-a"]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {"recipe": "glm", "name": "glm-a"}


def test_deployments_load_without_wait_prints_job_id(tmp_path, capsys):
    def handler(request):
        return httpx.Response(200, json={"job_id": "job-1"})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deployments", "load", "dep-1"])

    assert args.func(cli, args) == 0
    assert capsys.readouterr().out.strip() == "job-1"


@pytest.mark.parametrize("payload", [[], {"job_id": ""}], ids=["non-object", "empty-id"])
def test_deployments_load_rejects_malformed_job_id(tmp_path, payload):
    def handler(request):
        assert request.method == "POST"
        return httpx.Response(200, json=payload)

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deployments", "load", "dep-1", "--wait"])

    with pytest.raises(CliError, match="controller did not return a job id") as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_ERROR


def test_deployments_load_wait_succeeds(tmp_path, capsys):
    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"job_id": "job-1"})
        return httpx.Response(200, json={"job": {"status": "succeeded"}, "events": []})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deployments", "load", "dep-1", "--wait"])

    assert args.func(cli, args) == 0
    assert "succeeded" in capsys.readouterr().out


def test_deployments_load_wait_json_preserves_controller_response(tmp_path, capsys):
    payload = {
        "job": {"id": "job-1", "status": "succeeded"},
        "events": [{"id": 1, "phase": "load", "level": "info", "message": "ready"}],
    }

    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"job_id": "job-1"})
        assert request.url.path == "/api/jobs/job-1"
        return httpx.Response(200, json=payload)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "deployments", "load", "dep-1", "--wait"])

    assert args.func(cli, args) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == payload
    assert output.err == "load info ready\n"


def test_deployments_load_wait_failure_exits_five(tmp_path, capsys):
    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"job_id": "job-1"})
        return httpx.Response(
            200,
            json={"job": {"status": "failed", "error": "compose failed"}, "events": []},
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deployments", "load", "dep-1", "--wait"])

    assert args.func(cli, args) == EXIT_JOB


def test_deployments_delete_requires_yes(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"deleted": "dep-1"})

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "deployments", "delete", "dep-1"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


@pytest.mark.parametrize(
    "target",
    [["deployments", "dep-1", "web"], ["nodes", "node-1", "abc"]],
    ids=["deployment", "container"],
)
@pytest.mark.parametrize(
    ("flags", "expected"),
    [([], b"ready\n"), (["--json"], b'{"line": "ready"}\n')],
    ids=["text", "ndjson"],
)
def test_logs_follow_flushes_before_waiting_for_next_line(
    tmp_path, monkeypatch, target, flags, expected
):
    buffer = BytesIO()

    class LogStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b"ready\n"
            assert buffer.getvalue() == expected

    def handler(request):
        return httpx.Response(200, stream=LogStream())

    group, *identifiers = target
    cli = make_cli(handler, tmp_path, json_mode=bool(flags))
    args = build_parser().parse_args([*flags, group, "logs", *identifiers, "--follow"])

    with TextIOWrapper(buffer) as stdout, monkeypatch.context() as patch:
        patch.setattr(sys, "stdout", stdout)
        assert args.func(cli, args) == 0


def test_deploy_shortcut_creates_then_loads(tmp_path, capsys):
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path, request.content))
        if request.url.path == "/api/deployments":
            return httpx.Response(
                200,
                json={"deployment": {"id": "dep-1", "name": "glm"}, "roles": [], "stale": False},
            )
        if request.url.path == "/api/deployments/dep-1/load":
            return httpx.Response(200, json={"job_id": "job-1"})
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deploy", "glm", "--name", "glm-a", "--primary"])

    assert args.func(cli, args) == 0
    assert json.loads(calls[0][2]) == {"recipe": "glm", "name": "glm-a"}
    assert json.loads(calls[1][2]) == {"primary": True}
    assert capsys.readouterr().out.strip() == "job-1"


def test_deploy_shortcut_waits(tmp_path):
    def handler(request):
        if request.url.path == "/api/deployments":
            return httpx.Response(
                200,
                json={"deployment": {"id": "dep-1", "name": "glm"}, "roles": [], "stale": False},
            )
        if request.url.path == "/api/deployments/dep-1/load":
            return httpx.Response(200, json={"job_id": "job-1"})
        return httpx.Response(200, json={"job": {"status": "succeeded"}, "events": []})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deploy", "glm", "--wait"])

    assert args.func(cli, args) == 0


def test_deploy_conflict_points_at_load_or_redeploy(tmp_path):
    def handler(request):
        return httpx.Response(409, json={"detail": "deployment 'glm' already exists"})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["deploy", "glm"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert "deployments load" in str(excinfo.value)
