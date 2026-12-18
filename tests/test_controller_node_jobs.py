"""Tests for the controller's agent-job proxy routes."""

from __future__ import annotations

from types import SimpleNamespace

import httpx
from fastapi.testclient import TestClient

from spark_fleet.controller.agent_client import AgentError
from spark_fleet.controller.api import build_app
from spark_fleet.controller.gateway import FleetGateway
from spark_fleet.controller.metrics import MetricsStore
from spark_fleet.controller.nodes import NodeRegistry
from spark_fleet.shared.db import Database
from spark_fleet.shared.events import EventBus

TOKEN = "agent-token-0123456789"
STATE: dict = {}


class FakeAgentClient:
    def __init__(self, base_url, token):
        self.base_url = base_url
        self.token = token
        self.calls = []
        STATE.setdefault("instances", []).append(self)

    async def health(self):
        return {"status": "ok"}

    async def info(self):
        return {"node_id": "spark-01"}

    async def start_job(self, **kwargs):
        self.calls.append(("start", kwargs))
        if STATE.get("agent_error"):
            raise AgentError("agent rejected job")
        return "job-1"

    async def list_jobs(self):
        self.calls.append(("list", {}))
        return [{"job_id": "job-1", "state": "running"}]

    async def job_status(self, job_id):
        self.calls.append(("status", job_id))
        return {"job_id": job_id, "state": "succeeded", "exit_code": 0, "logs": "hi\n"}

    async def cancel_job(self, job_id):
        self.calls.append(("cancel", job_id))
        return True

    async def aclose(self):
        pass


class FakeRunner:
    async def cancel(self, job_id):
        return True


def make_client(tmp_path):
    STATE.clear()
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
        client_factory=FakeAgentClient,
    )
    client = TestClient(app)
    client.post(
        "/api/nodes",
        json={
            "id": "spark-01",
            "displayName": "spark-01",
            "lanIp": "192.0.2.1",
            "fabricIp": "198.51.100.1",
            "agentUrl": "http://192.0.2.1:8092",
        },
    )
    return client


def test_start_job_injects_required_labels(tmp_path):
    client = make_client(tmp_path)

    response = client.post(
        "/api/nodes/spark-01/jobs",
        json={"name": "hello", "image": "alpine", "command": ["echo", "hi"]},
    )

    assert response.status_code == 200
    assert response.json() == {"node_id": "spark-01", "job_id": "job-1"}
    instance = STATE["instances"][-1]
    assert instance.calls[0][0] == "start"
    assert instance.calls[0][1]["labels"] == {
        "spark.fleet.deployment": "cli",
        "spark.fleet.recipe": "cli",
        "spark.fleet.role": "cli",
    }


def test_start_job_explicit_labels_override_defaults(tmp_path):
    client = make_client(tmp_path)

    response = client.post(
        "/api/nodes/spark-01/jobs",
        json={
            "name": "hello",
            "image": "alpine",
            "command": ["echo", "hi"],
            "labels": {"spark.fleet.role": "debug"},
            "volumes": ["/tmp:/data"],
            "environment": {"FOO": "bar"},
        },
    )

    assert response.status_code == 200
    payload = STATE["instances"][-1].calls[0][1]
    assert payload["labels"]["spark.fleet.role"] == "debug"
    assert payload["labels"]["spark.fleet.deployment"] == "cli"
    assert payload["volumes"] == ["/tmp:/data"]
    assert payload["environment"] == {"FOO": "bar"}


def test_start_job_rejects_bad_body(tmp_path):
    client = make_client(tmp_path)

    response = client.post(
        "/api/nodes/spark-01/jobs",
        json={"name": "hello", "image": "alpine", "command": []},
    )

    assert response.status_code == 400


def test_unknown_node_is_404(tmp_path):
    client = make_client(tmp_path)

    response = client.post(
        "/api/nodes/missing/jobs",
        json={"name": "hello", "image": "alpine", "command": ["echo", "hi"]},
    )

    assert response.status_code == 404


def test_agent_failure_is_502(tmp_path):
    client = make_client(tmp_path)
    STATE["agent_error"] = True

    response = client.post(
        "/api/nodes/spark-01/jobs",
        json={"name": "hello", "image": "alpine", "command": ["echo", "hi"]},
    )

    assert response.status_code == 502


def test_list_and_status_proxy(tmp_path):
    client = make_client(tmp_path)

    listed = client.get("/api/nodes/spark-01/jobs")
    assert listed.status_code == 200
    assert listed.json() == {
        "node_id": "spark-01",
        "jobs": [{"job_id": "job-1", "state": "running"}],
    }

    status = client.get("/api/nodes/spark-01/jobs/job-1")
    assert status.status_code == 200
    assert status.json()["job"]["state"] == "succeeded"


def test_cancel_proxies(tmp_path):
    client = make_client(tmp_path)

    response = client.post("/api/nodes/spark-01/jobs/job-1/cancel")

    assert response.status_code == 200
    assert response.json() == {"node_id": "spark-01", "cancelled": True}


def test_invalid_job_fields_rejected_before_agent(tmp_path):
    client = make_client(tmp_path)
    for change in (
        {"name": "../bad"},
        {"labels": {"x": ""}},
        {"labels": {"bad/key": "v"}},
        {"command": [""]},
        {"image": "bad image"},
        {"environment": {"bad-key": "x"}},
    ):
        body = {"name": "good", "image": "alpine", "command": ["echo"]} | change
        before = len(STATE.get("instances", []))
        assert client.post("/api/nodes/spark-01/jobs", json=body).status_code == 400
        assert len(STATE.get("instances", [])) == before
    for body in ([], "bad", None):
        assert client.post("/api/nodes/spark-01/jobs", json=body).status_code == 400
