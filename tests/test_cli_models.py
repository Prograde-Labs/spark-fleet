"""Tests for model commands."""

from __future__ import annotations

import json

import httpx
import pytest
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_JOB, EXIT_USAGE, CliError


def test_models_list_renders_nodes(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "nodes": [
                    {
                        "node_id": "spark-01",
                        "models": {
                            "roots": [],
                            "models": [
                                {
                                    "repo": "org/model",
                                    "cached": True,
                                    "partial": False,
                                    "size_bytes": 1024,
                                    "error": None,
                                }
                            ],
                        },
                    }
                ]
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["models", "list"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "spark-01" in out
    assert "org/model" in out


def test_models_download_sends_expected_body(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200, json={"jobs": [{"node_id": "spark-01", "job_id": "job-1"}], "errors": []}
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        [
            "models", "download", "org/model",
            "--node", "spark-01", "--node", "spark-02",
            "--revision", "main", "--root", "/cache",
            "--allow-pattern", "*.safetensors",
        ]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {
        "repo": "org/model",
        "nodes": ["spark-01", "spark-02"],
        "root": "/cache",
        "revision": "main",
        "allowPatterns": ["*.safetensors"],
    }


def test_models_download_waits_and_fails_on_error(tmp_path, capsys):
    def handler(request):
        if request.url.path == "/api/models/download":
            return httpx.Response(
                200,
                json={
                    "jobs": [{"node_id": "spark-01", "job_id": "job-1"}],
                    "errors": [{"node_id": "spark-02", "error": "unreachable"}],
                },
            )
        return httpx.Response(
            200,
            json={
                "node_id": "spark-01",
                "job": {"id": "job-1", "state": "succeeded"},
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["models", "download", "org/model", "--node", "spark-01", "--wait"]
    )

    assert args.func(cli, args) == EXIT_JOB
    assert "unreachable" in capsys.readouterr().err


def test_models_remove_sends_confirm_and_requires_yes(tmp_path):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["params"] = dict(request.url.params)
        return httpx.Response(200, json={"removed": "org/model", "node_id": "spark-01"})

    cli = make_cli(handler, tmp_path, yes=True)
    args = build_parser().parse_args(
        ["models", "remove", "org/model", "--node", "spark-01"]
    )

    assert args.func(cli, args) == 0
    assert seen["method"] == "DELETE"
    assert seen["path"] == "/api/models/org/model"
    assert seen["params"]["confirm"] == "true"
    assert seen["params"]["node_id"] == "spark-01"


def test_models_remove_requires_yes(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"removed": "org/model", "node_id": "spark-01"})

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(
        ["--json", "models", "remove", "org/model", "--node", "spark-01"]
    )

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_models_jobs_list_show_cancel(tmp_path, capsys):
    def handler(request):
        if request.method == "POST":
            return httpx.Response(200, json={"node_id": "spark-01", "cancelled": True})
        if request.url.path == "/api/models/jobs":
            return httpx.Response(
                200,
                json={
                    "nodes": [
                        {
                            "node_id": "spark-01",
                            "jobs": [
                                {
                                    "id": "job-1",
                                    "repo": "org/model",
                                    "state": "running",
                                    "bytes_done": 0,
                                    "bytes_total": 1024,
                                    "files_done": 0,
                                    "files_total": 1,
                                    "error": None,
                                }
                            ],
                        }
                    ]
                },
            )
        return httpx.Response(
            200,
            json={
                "node_id": "spark-01",
                "job": {"id": "job-1", "repo": "org/model", "state": "succeeded"},
            },
        )

    cli = make_cli(handler, tmp_path)

    args = build_parser().parse_args(["models", "jobs", "list"])
    assert args.func(cli, args) == 0
    assert "job-1" in capsys.readouterr().out

    args = build_parser().parse_args(["models", "jobs", "show", "spark-01", "job-1"])
    assert args.func(cli, args) == 0
    assert "succeeded" in capsys.readouterr().out

    args = build_parser().parse_args(["models", "jobs", "cancel", "spark-01", "job-1"])
    assert args.func(cli, args) == 0
    assert "cancelled" in capsys.readouterr().out
