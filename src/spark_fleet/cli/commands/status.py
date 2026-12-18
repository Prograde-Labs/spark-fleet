"""`status`: one aggregate fleet snapshot."""

from __future__ import annotations

from typing import Any

from spark_fleet.cli.output import EXIT_ERROR, CliError


def register(subparsers) -> None:
    parser = subparsers.add_parser("status", help="Show a fleet snapshot")
    parser.set_defaults(func=handle)


def handle(cli, args) -> int:
    config = cli.client.request("GET", "/api/config")
    nodes = cli.client.request("GET", "/api/nodes").get("nodes", [])
    deployments = cli.client.request("GET", "/api/deployments").get("deployments", [])
    jobs = cli.client.request("GET", "/api/jobs", params={"limit": 20}).get("jobs", [])
    try:
        gateway = cli.client.request("GET", "/v1/models")
    except CliError as exc:
        # A gateway that is still loading must not fail the whole snapshot, but
        # auth and network failures are real problems the caller has to see.
        if exc.exit_code != EXIT_ERROR:
            raise
        gateway = {"error": str(exc)}

    data = {
        "url": cli.settings.url,
        "auth": cli.client.auth_mode,
        "config": config,
        "nodes": nodes,
        "deployments": deployments,
        "jobs": jobs,
        "gateway": gateway,
    }
    return cli.output(data, _render)


def _render(data: dict[str, Any]) -> None:
    print(f"Controller: {data['url']} ({data['auth']})")
    print(f"Nodes: {len(data['nodes'])}")
    for node in data["nodes"]:
        print(f"  {node.get('id')}  {node.get('lan_ip')}  last_seen={node.get('last_seen_at')}")
    loaded = [
        item for item in data["deployments"] if item["deployment"].get("status") == "loaded"
    ]
    print(f"Loaded deployments: {len(loaded)}")
    for item in loaded:
        deployment = item["deployment"]
        print(
            f"  {deployment.get('name')}  primary={bool(deployment.get('is_primary'))}"
            f"  stale={bool(item.get('stale'))}"
        )
    active = [job for job in data["jobs"] if job.get("status") in ("pending", "running")]
    failed = [job for job in data["jobs"] if job.get("status") == "failed"]
    print(f"Jobs: {len(active)} active, {len(failed)} failed")
    gateway = data["gateway"]
    if isinstance(gateway, dict) and "error" in gateway:
        print(f"Gateway: error {gateway['error']}")
