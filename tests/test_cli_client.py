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


def test_forbidden_clears_cached_session(tmp_path):
    settings = make_settings(tmp_path)
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    def handler(request):
        return httpx.Response(403, json={"detail": "forbidden"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH
    assert client.auth_mode == "open"
    assert read_session(settings.url, settings.session_file) is None


def test_bearer_unauthorized_clears_cached_session(tmp_path):
    settings = make_settings(tmp_path, token="bad")
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    def handler(request):
        return httpx.Response(401, json={"detail": "invalid bearer token"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH
    assert client.auth_mode == "bearer"
    assert read_session(settings.url, settings.session_file) is None


def test_second_unauthorized_after_login_clears_cached_session(tmp_path):
    settings = make_settings(tmp_path, password="pw")
    calls = {"login": 0}

    def handler(request):
        if request.url.path == "/api/login":
            calls["login"] += 1
            return httpx.Response(
                200,
                json={"csrf": "new-csrf"},
                headers={"set-cookie": "spark_fleet_session=new-cookie; Path=/; HttpOnly"},
            )
        return httpx.Response(401, json={"detail": "login required"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH
    assert calls["login"] == 1
    assert client.auth_mode == "open"
    assert read_session(settings.url, settings.session_file) is None


def test_rejected_login_exits_with_auth_code(tmp_path):
    def handler(request):
        return httpx.Response(401, json={"detail": "invalid credentials"})

    client = ControllerClient(
        make_settings(tmp_path, password="pw"), transport=httpx.MockTransport(handler)
    )

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH


def test_login_sends_bearer_header(tmp_path):
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["auth"] = request.headers.get("authorization")
        return httpx.Response(
            200,
            json={"csrf": "csrf"},
            headers={"set-cookie": "spark_fleet_session=cookie; Path=/; HttpOnly"},
        )

    client = ControllerClient(
        make_settings(tmp_path, token="tok"), transport=httpx.MockTransport(handler)
    )

    client.login("pw")

    assert seen["path"] == "/api/login"
    assert seen["auth"] == "Bearer tok"
    assert client.auth_mode == "bearer"


def test_stream_disconnect_maps_to_network_error(tmp_path):
    class Disconnecting(httpx.SyncByteStream):
        def __iter__(self):
            yield b"hello\n"
            raise httpx.ReadError("connection reset")

    def handler(request):
        return httpx.Response(200, stream=Disconnecting())

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        list(client.stream("/api/nodes/spark-01/logs"))
    assert excinfo.value.exit_code == EXIT_NETWORK


def test_malformed_login_json_exits_with_controller_error(tmp_path):
    def handler(request):
        return httpx.Response(200, content=b"not json")

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.login("pw")
    assert excinfo.value.exit_code == EXIT_ERROR


def test_non_dict_login_json_exits_with_controller_error(tmp_path):
    def handler(request):
        return httpx.Response(200, json=["not", "a", "dict"])

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.login("pw")
    assert excinfo.value.exit_code == EXIT_ERROR


def test_malformed_job_payload_exits_with_controller_error(tmp_path):
    clock = {"now": 0.0}

    def handler(request):
        return httpx.Response(200, json={"job": {"status": 3}, "events": []})

    client = ControllerClient(
        make_settings(tmp_path, wait_timeout=1.0),
        transport=httpx.MockTransport(handler),
        sleep=lambda seconds: clock.__setitem__("now", clock["now"] + seconds),
        clock=lambda: clock["now"],
    )

    with pytest.raises(CliError) as excinfo:
        client.wait_job("job-1", on_event=lambda event: None, timeout=1.0)
    assert excinfo.value.exit_code == EXIT_ERROR


def test_malformed_agent_job_payload_exits_with_controller_error(tmp_path):
    clock = {"now": 0.0}

    def handler(request):
        return httpx.Response(200, json={"node_id": "spark-01", "job": {"job_id": "job-1"}})

    client = ControllerClient(
        make_settings(tmp_path, wait_timeout=1.0),
        transport=httpx.MockTransport(handler),
        sleep=lambda seconds: clock.__setitem__("now", clock["now"] + seconds),
        clock=lambda: clock["now"],
    )

    with pytest.raises(CliError) as excinfo:
        client.wait_agent_job("spark-01", "job-1", on_state=lambda job: None, timeout=1.0)
    assert excinfo.value.exit_code == EXIT_ERROR


def test_non_list_events_exit_with_controller_error(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"job": {"status": "succeeded"}, "events": {"id": 1}})

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.wait_job("job-1", on_event=lambda event: None)
    assert excinfo.value.exit_code == EXIT_ERROR


def test_wait_model_job_returns_terminal_snapshot(tmp_path):
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        return httpx.Response(
            200,
            json={"node_id": "spark-01", "job": {"job_id": "job-1", "state": "succeeded"}},
        )

    client = ControllerClient(
        make_settings(tmp_path),
        transport=httpx.MockTransport(handler),
        sleep=lambda seconds: None,
    )
    states = []

    job = client.wait_model_job(
        "spark-01", "job-1", on_state=lambda snapshot: states.append(snapshot["state"])
    )

    assert seen["path"] == "/api/models/jobs/spark-01/job-1"
    assert job["state"] == "succeeded"
    assert states == ["succeeded"]


def test_logout_clears_cached_session(tmp_path):
    settings = make_settings(tmp_path)
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        return httpx.Response(204)

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    client.logout()

    assert seen["path"] == "/api/logout"
    assert client.auth_mode == "open"
    assert read_session(settings.url, settings.session_file) is None


def test_wait_timeout_does_not_overshoot(tmp_path):
    sleeps = []
    clock = {"now": 0.0}

    def sleep(seconds):
        sleeps.append(seconds)
        clock["now"] += seconds

    def handler(request):
        return httpx.Response(200, json={"job": {"status": "running"}, "events": []})

    client = ControllerClient(
        make_settings(tmp_path, wait_timeout=1.0),
        transport=httpx.MockTransport(handler),
        sleep=sleep,
        clock=lambda: clock["now"],
    )

    with pytest.raises(CliError) as excinfo:
        client.wait_job("job-1", on_event=lambda event: None, timeout=1.0)

    assert excinfo.value.exit_code == EXIT_JOB
    assert sleeps == [1.0]


def test_rejected_direct_login_clears_cached_session(tmp_path):
    settings = make_settings(tmp_path, password="pw")
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    def handler(request):
        return httpx.Response(401, json={"detail": "invalid credentials"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.login("pw")
    assert excinfo.value.exit_code == EXIT_AUTH
    assert client.auth_mode == "open"
    assert read_session(settings.url, settings.session_file) is None


def test_clear_session_drops_httpx_cookie_jar(tmp_path):
    settings = make_settings(tmp_path, password="pw")
    cookies = []
    logins = {"calls": 0}

    def handler(request):
        if request.url.path == "/api/login":
            logins["calls"] += 1
            if logins["calls"] == 1:
                return httpx.Response(
                    200,
                    json={"csrf": "csrf"},
                    headers={"set-cookie": "spark_fleet_session=jar-cookie; Path=/; HttpOnly"},
                )
            return httpx.Response(403, json={"detail": "login refused"})
        cookies.append(request.headers.get("cookie"))
        return httpx.Response(401, json={"detail": "login required"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_AUTH

    # The cookie httpx stored from the successful login must not be replayed
    # once the retried 401 cleared the session.
    with pytest.raises(CliError):
        client.request("GET", "/api/nodes")

    assert cookies[0] is None
    assert cookies[1] == "spark_fleet_session=jar-cookie"
    assert cookies[2] is None


def test_stream_bearer_unauthorized_clears_cached_session(tmp_path):
    settings = make_settings(tmp_path, token="bad")
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    def handler(request):
        return httpx.Response(401, json={"detail": "invalid bearer token"})

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        list(client.stream("/api/nodes/spark-01/logs"))
    assert excinfo.value.exit_code == EXIT_AUTH
    assert client.auth_mode == "bearer"
    assert read_session(settings.url, settings.session_file) is None


def test_stream_auth_body_disconnect_clears_session_and_maps_to_network_error(tmp_path):
    settings = make_settings(tmp_path)
    write_session(
        settings.url,
        CachedSession(cookie="cookie", csrf="csrf", expires_at=time.time() + 60),
        settings.session_file,
    )

    class Disconnecting(httpx.SyncByteStream):
        def __iter__(self):
            raise httpx.ReadError("connection reset")

    def handler(request):
        return httpx.Response(401, stream=Disconnecting())

    client = ControllerClient(settings, transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        list(client.stream("/api/nodes/spark-01/logs"))
    assert excinfo.value.exit_code == EXIT_NETWORK
    assert read_session(settings.url, settings.session_file) is None


def test_request_body_disconnect_maps_to_network_error(tmp_path):
    class Disconnecting(httpx.SyncByteStream):
        def __iter__(self):
            raise httpx.ReadError("connection reset")

    def handler(request):
        return httpx.Response(400, stream=Disconnecting())

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))

    with pytest.raises(CliError) as excinfo:
        client.request("GET", "/api/nodes")
    assert excinfo.value.exit_code == EXIT_NETWORK


def test_wait_timeout_does_not_start_request_after_deadline(tmp_path):
    clock = {"now": 0.0}
    requests = []

    def sleep(seconds):
        clock["now"] += seconds

    def handler(request):
        requests.append(request.url.path)
        return httpx.Response(200, json={"job": {"status": "running"}, "events": []})

    client = ControllerClient(
        make_settings(tmp_path, wait_timeout=0.5),
        transport=httpx.MockTransport(handler),
        sleep=sleep,
        clock=lambda: clock["now"],
    )

    with pytest.raises(CliError) as excinfo:
        client.wait_job("job-1", on_event=lambda event: None, timeout=0.5)

    assert excinfo.value.exit_code == EXIT_JOB
    assert len(requests) == 1


@pytest.mark.parametrize("path", ["a/../b", "a//b", "a/."])
def test_encode_path_rejects_unsafe_segments(path):
    with pytest.raises(CliError) as exc:
        encode_path(path)
    assert exc.value.exit_code == 2


def test_credentials_are_scoped_to_management_routes(tmp_path):
    seen = {}

    def handler(request):
        seen[request.url.path] = request.headers
        return httpx.Response(200, json={})

    client = ControllerClient(
        make_settings(tmp_path, token="secret"), transport=httpx.MockTransport(handler)
    )
    for path in ("/health", "/v1/models", "/api/nodes"):
        client.request("GET", path)
    list(client.stream("/events"))
    assert all(
        "authorization" not in seen[p] and "cookie" not in seen[p]
        for p in ("/health", "/v1/models")
    )
    assert all(seen[p]["authorization"] == "Bearer secret" for p in ("/api/nodes", "/events"))


def test_cache_cleanup_does_not_mask_auth_failure(tmp_path, monkeypatch):
    def fail(*args):
        raise OSError("disk")

    monkeypatch.setattr("spark_fleet.cli.client.delete_session", fail)
    client = ControllerClient(
        make_settings(tmp_path, token="bad"),
        transport=httpx.MockTransport(lambda request: httpx.Response(401)),
    )
    with pytest.raises(CliError) as exc:
        client.request("GET", "/api/nodes")
    assert exc.value.exit_code == EXIT_AUTH


@pytest.mark.parametrize("family", ["controller", "agent", "model"])
@pytest.mark.parametrize("network_error", [False, True])
def test_poll_request_cannot_outlive_budget(tmp_path, family, network_error):
    now = [0.0]

    def handler(request):
        assert request.extensions["timeout"]["read"] == 1
        now[0] = 2.0
        if network_error:
            raise httpx.ReadTimeout("slow", request=request)
        return httpx.Response(
            200, json={"job": {"status": "succeeded", "state": "succeeded"}, "events": []}
        )

    client = ControllerClient(
        make_settings(tmp_path, wait_timeout=1),
        transport=httpx.MockTransport(handler),
        clock=lambda: now[0],
    )
    with pytest.raises(CliError) as exc:
        if family == "controller":
            client.wait_job("j", on_event=lambda event: None)
        elif family == "agent":
            client.wait_agent_job("n", "j", on_state=lambda job: None)
        else:
            client.wait_model_job("n", "j", on_state=lambda job: None)
    assert exc.value.exit_code == EXIT_JOB


def test_login_cache_write_error_is_usage_error(tmp_path, monkeypatch):
    def fail(*args):
        raise OSError("disk full")

    monkeypatch.setattr("spark_fleet.cli.client.write_session", fail)
    client = ControllerClient(
        make_settings(tmp_path),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json={"csrf": "x"},
                headers={"set-cookie": "spark_fleet_session=cookie; Path=/"},
            )
        ),
    )
    with pytest.raises(CliError, match="could not write session cache") as exc:
        client.login("password")
    assert exc.value.exit_code == 2


def test_login_cookie_not_sent_to_public_routes(tmp_path):
    seen = {}

    def handler(request):
        seen[request.url.path] = request.headers
        if request.url.path == "/api/login":
            return httpx.Response(
                200,
                json={"csrf": "x"},
                headers={"set-cookie": "spark_fleet_session=cookie; Path=/"},
            )
        return httpx.Response(200, json={})

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))
    client.login("password")
    client.request("GET", "/health")
    client.request("GET", "/v1/models")
    client.request("POST", "/api/nodes")
    assert all("cookie" not in seen[path] for path in ("/health", "/v1/models"))
    assert seen["/api/nodes"]["x-csrf-token"] == "x"


@pytest.mark.parametrize("stream", [False, True])
def test_response_cookies_never_reach_public_routes(tmp_path, stream):
    seen = {}

    def handler(request):
        seen[request.url.path] = request.headers
        if request.url.path == "/api/nodes":
            return httpx.Response(200, json={}, headers={"set-cookie": "other=secret; Path=/"})
        return httpx.Response(200, json={})

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))
    if stream:
        list(client.stream("/api/nodes"))
    else:
        client.request("GET", "/api/nodes")
    client.request("GET", "/v1/models")
    assert "cookie" not in seen["/v1/models"]


@pytest.mark.parametrize("family", ["controller", "agent", "model"])
def test_lazy_login_retry_respects_poll_budget(tmp_path, family):
    now = [0.0]
    poll_calls = 0

    def handler(request):
        nonlocal poll_calls
        read_timeout = request.extensions["timeout"]["read"]
        if request.url.path == "/api/login":
            assert read_timeout == pytest.approx(0.8)
            now[0] = 0.6
            return httpx.Response(
                200,
                json={"csrf": "csrf"},
                headers={"set-cookie": "spark_fleet_session=cookie; Path=/"},
            )
        poll_calls += 1
        if poll_calls == 1:
            assert read_timeout == pytest.approx(1.0)
            now[0] = 0.2
            return httpx.Response(401, json={"detail": "login required"})
        assert read_timeout == pytest.approx(0.4)
        now[0] = 1.1
        return httpx.Response(
            200, json={"job": {"status": "succeeded", "state": "succeeded"}, "events": []}
        )

    client = ControllerClient(
        make_settings(tmp_path, password="pw", wait_timeout=1),
        transport=httpx.MockTransport(handler),
        clock=lambda: now[0],
    )
    with pytest.raises(CliError) as exc:
        if family == "controller":
            client.wait_job("j", on_event=lambda event: None)
        elif family == "agent":
            client.wait_agent_job("n", "j", on_state=lambda job: None)
        else:
            client.wait_model_job("n", "j", on_state=lambda job: None)
    assert exc.value.exit_code == EXIT_JOB
    assert poll_calls == 2


@pytest.mark.parametrize("operation", ["request", "stream", "login"])
def test_cookies_cleared_when_response_read_fails(tmp_path, monkeypatch, operation):
    seen = {}

    class BrokenBody(httpx.SyncByteStream):
        def __iter__(self):
            raise httpx.ReadError("disconnected")
            yield b""

    def handler(request):
        seen[request.url.path] = request.headers
        if request.url.path in ("/api/nodes", "/api/login"):
            return httpx.Response(
                200, headers={"set-cookie": "other=secret; Path=/"}, stream=BrokenBody()
            )
        return httpx.Response(200, json={})

    client = ControllerClient(make_settings(tmp_path), transport=httpx.MockTransport(handler))
    if operation == "stream":
        send = client._client.send

        def broken_send(request, **kwargs):
            response = send(request, **kwargs)
            if request.url.path == "/api/nodes":
                response.read()
            return response

        monkeypatch.setattr(client._client, "send", broken_send)
    with pytest.raises(CliError) as exc:
        if operation == "request":
            client.request("GET", "/api/nodes")
        elif operation == "stream":
            list(client.stream("/api/nodes"))
        else:
            client.login("pw")
    assert exc.value.exit_code == EXIT_NETWORK
    client.request("GET", "/v1/models")
    assert "cookie" not in seen["/v1/models"]
