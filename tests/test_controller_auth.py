"""Tests for controller bearer-token authentication."""

from __future__ import annotations

from types import SimpleNamespace

import httpx
from fastapi.testclient import TestClient

from spark_fleet.controller.api import build_app
from spark_fleet.controller.gateway import FleetGateway
from spark_fleet.controller.metrics import MetricsStore
from spark_fleet.controller.nodes import NodeRegistry
from spark_fleet.shared.db import Database
from spark_fleet.shared.events import EventBus

SECRET = "s" * 40
PASSWORD = "hunter2"
TOKEN = "agent-token-0123456789"

NODE_BODY = {
    "id": "spark-01",
    "displayName": "spark-01",
    "lanIp": "192.0.2.1",
    "fabricIp": "198.51.100.1",
    "agentUrl": "http://192.0.2.1:8092",
}


class FakeAgentClient:
    def __init__(self, base_url, token):
        self.base_url = base_url
        self.token = token

    async def health(self):
        return {"status": "ok"}

    async def info(self):
        return {"node_id": "spark-01"}

    async def aclose(self):
        pass


class FakeRunner:
    async def cancel(self, job_id):
        return True


def make_app(tmp_path, *, login_enabled):
    db = Database(tmp_path / "fleet.db")
    registry = NodeRegistry(db, TOKEN, client_factory=FakeAgentClient)
    recipes_dir = tmp_path / "recipes"
    recipes_dir.mkdir()
    app = build_app(
        db=db,
        registry=registry,
        deployments=SimpleNamespace(),
        gateway=FleetGateway(
            db,
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json={"data": []})),
        ),
        metrics_store=MetricsStore(db),
        runner=FakeRunner(),
        bus=EventBus(),
        recipes_dir=recipes_dir,
        agent_token=TOKEN,
        session_secret=SECRET if login_enabled else None,
        ui_password=PASSWORD if login_enabled else None,
        client_factory=FakeAgentClient,
    )
    return TestClient(app)


def test_valid_bearer_authorizes_reads_and_mutations(tmp_path):
    client = make_app(tmp_path, login_enabled=True)
    headers = {"Authorization": f"Bearer {TOKEN}"}

    assert client.get("/api/nodes", headers=headers).status_code == 200
    response = client.post("/api/nodes", headers=headers, json=NODE_BODY)
    assert response.status_code == 200


def test_invalid_bearer_is_rejected(tmp_path):
    client = make_app(tmp_path, login_enabled=True)

    response = client.get("/api/nodes", headers={"Authorization": "Bearer wrong"})

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


def test_cookie_session_still_requires_csrf(tmp_path):
    client = make_app(tmp_path, login_enabled=True)
    login = client.post("/api/login", json={"password": PASSWORD})
    csrf = login.json()["csrf"]

    assert client.post("/api/nodes", json=NODE_BODY).status_code == 403
    allowed = client.post("/api/nodes", json=NODE_BODY, headers={"X-CSRF-Token": csrf})
    assert allowed.status_code == 200


def test_login_disabled_allows_anonymous_access(tmp_path):
    client = make_app(tmp_path, login_enabled=False)

    assert client.get("/api/nodes").status_code == 200
    assert client.post("/api/nodes", json=NODE_BODY).status_code == 200


def test_session_reports_bearer_authentication(tmp_path):
    client = make_app(tmp_path, login_enabled=True)

    response = client.get("/api/session", headers={"Authorization": f"Bearer {TOKEN}"})

    assert response.status_code == 200
    assert response.json() == {"enabled": True, "authenticated": True, "csrf": None}


def test_events_accepts_bearer(tmp_path):
    client = make_app(tmp_path, login_enabled=True)

    with client.stream("GET", "/events", headers={"Authorization": f"Bearer {TOKEN}"}) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
