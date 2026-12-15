"""Tests for the CLI controller HTTP client."""

from __future__ import annotations

import time

import httpx
import pytest

from spark_fleet.cli.client import ControllerClient, encode_path, encode_segment
from spark_fleet.cli.config import CachedSession, Settings, read_session, write_session
from spark_fleet.cli.output import EXIT_AUTH, EXIT_ERROR, EXIT_JOB, EXIT_NETWORK, CliError


def make_settings(tmp_path, *, token=None, password=None, wait_timeout=5.0):
    return Settings(
        url="http://controller.test",
        token=token,
        password=password,
        timeout=5.0,
        wait_timeout=wait_timeout,
        json=False,
        yes=False,
        config_path=tmp_path / "config.toml",
        session_file=tmp_path / "session.json",
    )


def test_bearer_header_is_sent(tmp_path):
    seen = {}

    def handler(request):
        seen["auth"] = request.headers.get("authorization")
        return httpx.Response(200, json={"ok": True})

    client = ControllerClient(
        make_settings(tmp_path, token="tok"), transport=httpx.MockTransport(handler)
    )

    assert client.request("GET", "/api/nodes") == {"ok": True}
    assert seen["auth"] == "Bearer tok"
    assert client.auth_mode == "bearer"


def test_session_cookie_and_csrf_are_sent(tmp_path):
    settings = make_settings(tmp_path)
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )
    seen = {}

    def handler(request):
        seen["cookie"] = request.headers.get("cookie")
        seen["csrf"] = request.headers.get("x-csrf-token")
        return httpx.Response(200, json={})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    client.request("POST", "/api/nodes", json={})
    assert seen["cookie"] == "spark_fleet_session=cookie"
    assert seen["csrf"] == "csrf"


def test_lazy_login_on_401(tmp_path):
    settings = make_settings(tmp_path, password="pw")

    def handler(request):
        if request.url.path == "/api/login":
            return httpx.Response(
                200,
                json={"authenticated": True, "csrf": "new-csrf"},
                headers={"set-cookie": "spark_fleet_session=new-cookie; Path=/; HttpOnly"},
            )
        if request.headers.get("cookie") == "spark_fleet_session=new-cookie":
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(401, json={"detail": "login required"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    assert client.request("GET", "/api/nodes") == {"ok": True}
    assert client.auth_mode == "session"
    assert read_session(settings.url, settings.session_file) is not None


def test_invalid_bearer_exits_with_auth_code(tmp_path):
    def handler(request):
        return httpx.Response(401, json={"detail": "invalid bearer token"})

    client = ControllerClient(
        make_settings(tmp_path, token="bad"), transport=httpx.MockTransport(handler)
    )

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH


def test_stale_session_is_cleared(tmp_path):
    settings = make_settings(tmp_path)
    write_session(
        settings.url,
        CachedSession(cookie="old", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    def handler(request):
        return httpx.Response(401, json={"detail": "session expired"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH
    assert read_session(settings.url, settings.session_file) is None


def test_http_error_maps_to_controller_error(tmp_path):
    def handler(request):
        return httpx.Response(400, json={"detail": "bad request"})

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_ERROR
    assert str(excinfo.value) == "bad request"


def test_network_error_maps_to_network_code(tmp_path):
    def handler(request):
        raise httpx.ConnectError("boom", request=request)

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_NETWORK


def test_malformed_json_maps_to_controller_error(tmp_path):
    def handler(request):
        return httpx.Response(200, content=b"not json")

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_ERROR


def test_encode_path_keeps_slashes_and_encodes_parts():
    assert encode_path("org/model") == "org/model"
    assert encode_path("org/mo del") == "org/mo%20del"
    assert encode_segment("a/b") == "a%2Fb"


def test_wait_job_prints_only_new_events(tmp_path):
    state = {"calls": 0}

    def handler(request):
        state["calls"] += 1
        if state["calls"] == 1:
            return httpx.Response(
                200,
                json={
                    "job": {"status": "running"},
                    "events": [{"id": 1, "message": "started"}],
                },
            )
        return httpx.Response(
            200,
            json={
                "job": {"status": "succeeded"},
                "events": [
                    {"id": 1, "message": "started"},
                    {"id": 2, "message": "done"},
                ],
            },
        )

    client = ControllerClient(
        make_settings(tmp_path),
        transport=httpx.MockTransport(handler),
        sleep=lambda seconds: None,
    )
    events = []

    job = client.wait_job("job-1", on_event=events.append, timeout=10)

    assert job["status"] == "succeeded"
    assert [event["message"] for event in events] == ["started", "done"]


def test_wait_job_times_out(tmp_path):
    clock = {"now": 0.0}

    def handler(request):
        return httpx.Response(200, json={"job": {"status": "running"}, "events": []})

    client = ControllerClient(
        make_settings(tmp_path, wait_timeout=1.0),
        transport=httpx.MockTransport(handler),
        sleep=lambda seconds: clock.__setitem__("now", clock["now"] + seconds),
        clock=lambda: clock["now"],
    )

    with pytest.raises(CliError) as excinfo:
        client.wait_job("job-1", on_event=lambda event: None, timeout=1.0)
    assert excinfo.value.exit_code == EXIT_JOB


def test_wait_agent_job_returns_terminal_snapshot(tmp_path):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "node_id": "spark-01",
                "job": {
                    "job_id": "job-1",
                    "state": "succeeded",
                    "exit_code": 0,
                    "logs": "hi\n",
                },
            },
        )

    client = ControllerClient(
        make_settings(tmp_path),
        transport=httpx.MockTransport(handler),
        sleep=lambda seconds: None,
    )
    states = []

    job = client.wait_agent_job(
        "spark-01", "job-1", on_state=lambda snapshot: states.append(snapshot["state"])
    )

    assert job["state"] == "succeeded"
    assert states == ["succeeded"]
