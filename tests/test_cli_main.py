"""Tests for the CLI entry point, parser, status, and auth commands."""

from __future__ import annotations

import json
import time

import httpx
import pytest
from cli_support import make_cli, make_settings

from spark_fleet.cli.config import CachedSession, read_session, write_session
from spark_fleet.cli.main import build_parser, main
from spark_fleet.cli.output import EXIT_AUTH, EXIT_NETWORK, EXIT_USAGE, CliError


def test_parser_accepts_status_and_auth():
    for argv in (["status"], ["login"], ["logout"], ["doctor"]):
        args = build_parser().parse_args(argv)
        assert callable(args.func)


def test_main_reports_bad_config(tmp_path, capsys):
    config = tmp_path / "config.toml"
    config.write_text("bogus = 1\n", encoding="utf-8")

    assert main(["--config", str(config), "status"]) == EXIT_USAGE
    assert "unknown config keys" in capsys.readouterr().err


def test_status_aggregates_controller_data(tmp_path, capsys):
    def handler(request):
        path = request.url.path
        if path == "/api/config":
            return httpx.Response(200, json={"authEnabled": False})
        if path == "/api/nodes":
            return httpx.Response(200, json={"nodes": []})
        if path == "/api/deployments":
            return httpx.Response(200, json={"deployments": []})
        if path == "/api/jobs":
            return httpx.Response(200, json={"jobs": []})
        if path == "/v1/models":
            return httpx.Response(200, json={"data": []})
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "status"])

    assert args.func(cli, args) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["url"] == "http://controller.test"
    assert data["auth"] == "open"
    assert data["config"] == {"authEnabled": False}
    assert data["nodes"] == []
    assert data["gateway"] == {"data": []}


def test_status_survives_gateway_error(tmp_path, capsys):
    def handler(request):
        if request.url.path == "/v1/models":
            return httpx.Response(503, json={"detail": "loading"})
        if request.url.path == "/api/jobs":
            return httpx.Response(200, json={"jobs": []})
        if request.url.path in ("/api/config", "/api/nodes", "/api/deployments"):
            key = {"config": None, "nodes": "nodes", "deployments": "deployments"}[
                request.url.path.split("/")[-1]
            ]
            return httpx.Response(200, json={key: []} if key else {"authEnabled": False})
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "status"])

    assert args.func(cli, args) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["gateway"] == {"error": "loading"}


def test_status_text_reports_gateway_error(tmp_path, capsys):
    def handler(request):
        path = request.url.path
        if path == "/v1/models":
            return httpx.Response(503, json={"detail": "loading"})
        if path == "/api/config":
            return httpx.Response(200, json={"authEnabled": False})
        if path == "/api/nodes":
            return httpx.Response(200, json={"nodes": []})
        if path == "/api/deployments":
            return httpx.Response(200, json={"deployments": []})
        if path == "/api/jobs":
            return httpx.Response(200, json={"jobs": []})
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["status"])

    assert args.func(cli, args) == 0
    assert "Gateway: error loading" in capsys.readouterr().out


def test_status_propagates_gateway_auth_error(tmp_path):
    def handler(request):
        path = request.url.path
        if path == "/v1/models":
            return httpx.Response(401, json={"detail": "login required"})
        if path == "/api/config":
            return httpx.Response(200, json={"authEnabled": True})
        if path == "/api/nodes":
            return httpx.Response(200, json={"nodes": []})
        if path == "/api/deployments":
            return httpx.Response(200, json={"deployments": []})
        if path == "/api/jobs":
            return httpx.Response(200, json={"jobs": []})
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "status"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_AUTH


def test_status_propagates_gateway_network_error(tmp_path):
    def handler(request):
        path = request.url.path
        if path == "/v1/models":
            raise httpx.ConnectError("boom", request=request)
        if path == "/api/config":
            return httpx.Response(200, json={"authEnabled": False})
        if path == "/api/nodes":
            return httpx.Response(200, json={"nodes": []})
        if path == "/api/deployments":
            return httpx.Response(200, json={"deployments": []})
        if path == "/api/jobs":
            return httpx.Response(200, json={"jobs": []})
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "status"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_NETWORK


def test_login_requires_a_password(tmp_path):
    cli = make_cli(lambda request: httpx.Response(200, json={}), tmp_path)
    args = build_parser().parse_args(["login"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE
    assert "password" in str(excinfo.value)


def test_login_posts_password_and_reports(tmp_path, capsys):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={"authenticated": True, "csrf": "csrf"},
            headers={"set-cookie": "spark_fleet_session=cookie; Path=/; HttpOnly"},
        )

    cli = make_cli(handler, tmp_path, password="pw", json_mode=True)
    args = build_parser().parse_args(["--json", "login"])

    assert args.func(cli, args) == 0
    assert seen["body"] == {"password": "pw"}
    # The controller payload is passed through unchanged, including ``csrf``.
    assert json.loads(capsys.readouterr().out) == {"authenticated": True, "csrf": "csrf"}


def test_logout_posts_and_clears(tmp_path, capsys):
    settings = make_settings(tmp_path)
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    def handler(request):
        assert request.method == "POST"
        return httpx.Response(200, json={"authenticated": False, "detail": "bye"})

    cli = make_cli(handler, tmp_path, json_mode=True)
    assert cli.client.auth_mode == "session"
    args = build_parser().parse_args(["--json", "logout"])

    assert args.func(cli, args) == 0
    # The controller's logout payload is passed through unchanged.
    assert json.loads(capsys.readouterr().out) == {
        "authenticated": False,
        "detail": "bye",
    }
    assert read_session(settings.url, settings.session_file) is None


def test_logout_bodyless_payload_is_passed_through(tmp_path, capsys):
    def handler(request):
        assert request.method == "POST"
        return httpx.Response(204)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "logout"])

    assert args.func(cli, args) == 0
    # A 204 has no payload, so JSON output is ``null`` rather than a fabricated body.
    assert json.loads(capsys.readouterr().out) is None
    assert read_session(cli.settings.url, cli.settings.session_file) is None


def test_logout_text_mode_prints_logged_out(tmp_path, capsys):
    cli = make_cli(lambda request: httpx.Response(200, json={"authenticated": False}), tmp_path)
    args = build_parser().parse_args(["logout"])

    assert args.func(cli, args) == 0
    assert "logged out" in capsys.readouterr().out


def test_doctor_reports_config_and_auth(tmp_path, capsys):
    def handler(request):
        path = request.url.path
        if path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        if path == "/api/config":
            return httpx.Response(200, json={"authEnabled": False})
        if path == "/api/session":
            return httpx.Response(
                200, json={"enabled": False, "authenticated": False, "csrf": None}
            )
        return httpx.Response(404)

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "doctor"])

    assert args.func(cli, args) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["health"] == {"status": "ok"}
    assert data["auth"] == "open"
    assert data["config_path"].endswith("config.toml")
