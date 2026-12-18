"""Tests for metrics, settings, and gateway commands."""

from __future__ import annotations

import json

import httpx
from cli_support import make_cli

from spark_fleet.cli.main import build_parser


def test_metrics_node_sends_window_and_renders(tmp_path, capsys):
    seen = {}

    def handler(request):
        seen["params"] = dict(request.url.params)
        return httpx.Response(
            200,
            json={"latest": {"mem_used": 1}, "series": {"mem_used": [1, 2]}},
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["metrics", "node", "spark-01", "--since", "1.5", "--until", "2.5", "--limit", "10"]
    )

    assert args.func(cli, args) == 0
    assert seen["params"] == {"since": "1.5", "until": "2.5", "limit": "10"}
    out = capsys.readouterr().out
    assert "mem_used" in out


def test_metrics_inference_prints_totals(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "totals": {"requests": 4, "errors": 0},
                "series": [{"requests": 4}],
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["metrics", "inference", "dep-1"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "requests: 4" in out
    assert "series: 1" in out


def test_settings_list_and_set(tmp_path, capsys):
    seen = {}

    def handler(request):
        if request.method == "PUT":
            seen["path"] = request.url.path
            seen["body"] = json.loads(request.content)
            return httpx.Response(200, json={"key": "rollback_policy", "value": "leave-down"})
        return httpx.Response(200, json={"settings": {"rollback_policy": "restore"}})

    cli = make_cli(handler, tmp_path)

    args = build_parser().parse_args(["settings", "list"])
    assert args.func(cli, args) == 0
    assert "restore" in capsys.readouterr().out

    args = build_parser().parse_args(["settings", "set", "rollback_policy", "leave-down"])
    assert args.func(cli, args) == 0
    assert seen["path"] == "/api/settings/rollback_policy"
    assert seen["body"] == {"value": "leave-down"}
    assert "leave-down" in capsys.readouterr().out


def test_gateway_models_renders_ids(tmp_path, capsys):
    def handler(request):
        assert request.url.path == "/v1/models"
        return httpx.Response(
            200,
            json={"object": "list", "data": [{"id": "spark-active", "object": "model"}]},
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["gateway", "models"])

    assert args.func(cli, args) == 0
    assert "spark-active" in capsys.readouterr().out
