"""Node, container-log, agent-job, and `run` commands."""

from __future__ import annotations

import json
import re
import secrets
import sys
import time
from typing import Any

from spark_fleet.cli.client import encode_segment
from spark_fleet.cli.output import (
    EXIT_ERROR,
    EXIT_JOB,
    EXIT_OK,
    EXIT_USAGE,
    CliError,
    print_fields,
    print_json,
    print_table,
)

JOB_NAME_PATTERN = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")


def register(subparsers) -> None:
    parser = subparsers.add_parser("nodes", help="Manage fleet nodes")
    group = parser.add_subparsers(dest="nodes_command", required=True)

    command = group.add_parser("list", help="List nodes")
    command.set_defaults(func=list_nodes)

    command = group.add_parser("show", help="Show one node")
    command.add_argument("node_id")
    command.set_defaults(func=show_node)

    command = group.add_parser("add", help="Register a node")
    command.add_argument("--id", required=True)
    command.add_argument("--display-name", required=True)
    command.add_argument("--lan-ip", required=True)
    command.add_argument("--fabric-ip", required=True)
    command.add_argument("--agent-url", required=True)
    command.add_argument("--disabled", action="store_true")
    command.set_defaults(func=add_node)

    command = group.add_parser("update", help="Update a node")
    command.add_argument("node_id")
    command.add_argument("--display-name")
    command.add_argument("--lan-ip")
    command.add_argument("--fabric-ip")
    command.add_argument("--agent-url")
    enabled = command.add_mutually_exclusive_group()
    enabled.add_argument("--enable", action="store_true")
    enabled.add_argument("--disable", action="store_true")
    command.set_defaults(func=update_node)

    command = group.add_parser("remove", help="Delete a node")
    command.add_argument("node_id")
    command.set_defaults(func=remove_node)

    command = group.add_parser("check", help="Probe a node")
    command.add_argument("node_id")
    command.set_defaults(func=check_node)

    command = group.add_parser("containers", help="List node containers")
    command.add_argument("node_id")
    command.add_argument("--deployment")
    command.add_argument("--role")
    command.set_defaults(func=list_containers)

    command = group.add_parser("logs", help="Show container logs")
    command.add_argument("node_id")
    command.add_argument("container_id")
    command.add_argument("--tail", type=int, default=200)
    command.add_argument("--follow", action="store_true")
    command.set_defaults(func=container_logs)

    jobs = group.add_parser("jobs", help="Manage one-shot agent jobs")
    jobs_group = jobs.add_subparsers(dest="jobs_command", required=True)
    command = jobs_group.add_parser("list")
    command.add_argument("node_id")
    command.set_defaults(func=list_node_jobs)
    command = jobs_group.add_parser("show")
    command.add_argument("node_id")
    command.add_argument("job_id")
    command.set_defaults(func=show_node_job)
    command = jobs_group.add_parser("cancel")
    command.add_argument("node_id")
    command.add_argument("job_id")
    command.set_defaults(func=cancel_node_job)

    command = subparsers.add_parser(
        "run",
        help="Run a one-shot command on a node",
        epilog="Pass the command and its arguments after --.",
        argv_after_separator=True,
    )
    command.add_argument("node_id")
    command.add_argument("--image", required=True)
    command.add_argument("--name")
    command.add_argument("--volume", action="append", default=[])
    command.add_argument("--env", action="append", default=[])
    command.add_argument("--label", action="append", default=[])
    command.add_argument("--wait", action="store_true")
    command.set_defaults(func=run_job)


def _timestamp(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return "-"
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(value))


def _pairs(values, name: str) -> dict[str, str]:
    result = {}
    for item in values:
        key, separator, value = item.partition("=")
        if not separator or not key:
            raise CliError(f"invalid --{name} value: {item!r} (expected K=V)", EXIT_USAGE)
        result[key] = value
    return result


def list_nodes(cli, args) -> int:
    payload = cli.client.request("GET", "/api/nodes")
    return cli.output(payload, lambda data: _render_nodes(data.get("nodes", [])))


def _render_nodes(nodes) -> None:
    print_table(
        ["ID", "NAME", "LAN IP", "FABRIC IP", "ENABLED", "LAST SEEN"],
        [
            [
                node.get("id", ""),
                node.get("display_name", ""),
                node.get("lan_ip", ""),
                node.get("fabric_ip", ""),
                str(bool(node.get("enabled"))),
                _timestamp(node.get("last_seen_at")),
            ]
            for node in nodes
        ],
    )


def show_node(cli, args) -> int:
    payload = cli.client.request("GET", "/api/nodes")
    node = next(
        (item for item in payload.get("nodes", []) if item.get("id") == args.node_id),
        None,
    )
    if node is None:
        raise CliError(f"node {args.node_id!r} not found", EXIT_ERROR, status=404)
    return cli.output(payload, lambda _: print_fields(node))


def add_node(cli, args) -> int:
    body = {
        "id": args.id,
        "displayName": args.display_name,
        "lanIp": args.lan_ip,
        "fabricIp": args.fabric_ip,
        "agentUrl": args.agent_url,
        "enabled": not args.disabled,
    }
    payload = cli.client.request("POST", "/api/nodes", json=body)
    return cli.output(payload, lambda data: print(data["id"]))


def update_node(cli, args) -> int:
    body: dict[str, Any] = {}
    for flag, key in (
        ("display_name", "displayName"),
        ("lan_ip", "lanIp"),
        ("fabric_ip", "fabricIp"),
        ("agent_url", "agentUrl"),
    ):
        value = getattr(args, flag)
        if value is not None:
            body[key] = value
    if args.enable:
        body["enabled"] = True
    elif args.disable:
        body["enabled"] = False
    if not body:
        raise CliError("no updates requested", EXIT_USAGE)
    payload = cli.client.request(
        "PUT", f"/api/nodes/{encode_segment(args.node_id)}", json=body
    )
    return cli.output(payload, lambda data: print(data["id"]))


def remove_node(cli, args) -> int:
    if not cli.confirm(f"Delete node {args.node_id}"):
        return EXIT_OK
    payload = cli.client.request(
        "DELETE", f"/api/nodes/{encode_segment(args.node_id)}"
    )
    return cli.output(payload, lambda data: print(data["deleted"]))


def check_node(cli, args) -> int:
    payload = cli.client.request(
        "POST", f"/api/nodes/{encode_segment(args.node_id)}/check"
    )
    return cli.output(
        payload,
        lambda data: print(
            f"{data['node']['id']}: healthy={data['healthy']}"
            + (f" error={data['error']}" if data.get("error") else "")
        ),
    )


def list_containers(cli, args) -> int:
    params = {}
    if args.deployment is not None:
        params["deployment"] = args.deployment
    if args.role is not None:
        params["role"] = args.role
    payload = cli.client.request(
        "GET",
        f"/api/nodes/{encode_segment(args.node_id)}/containers",
        params=params or None,
    )
    return cli.output(payload, lambda data: _render_containers(data.get("containers", [])))


def _render_containers(containers) -> None:
    print_table(
        ["ID", "NAME", "STATE", "STATUS", "HEALTH"],
        [
            [
                item.get("id", "")[:12],
                item.get("name", ""),
                item.get("state", ""),
                item.get("status", ""),
                item.get("health") or "-",
            ]
            for item in containers
        ],
    )


def container_logs(cli, args) -> int:
    path = (
        f"/api/nodes/{encode_segment(args.node_id)}"
        f"/containers/{encode_segment(args.container_id)}/logs"
    )
    params = {"tail": args.tail}
    if args.follow:
        for line in cli.client.stream(f"{path}/stream", params=params):
            if cli.json:
                print(json.dumps({"line": line}), flush=True)
            else:
                print(line, flush=True)
        return EXIT_OK
    payload = cli.client.request("GET", path, params=params)
    return cli.output(payload, lambda data: sys.stdout.write(data.get("logs", "")))


def list_node_jobs(cli, args) -> int:
    payload = cli.client.request(
        "GET", f"/api/nodes/{encode_segment(args.node_id)}/jobs"
    )
    return cli.output(payload, lambda data: _render_node_jobs(data.get("jobs", [])))


def _render_node_jobs(jobs) -> None:
    print_table(
        ["JOB", "STATE", "EXIT CODE"],
        [
            [job.get("job_id", ""), job.get("state", ""), str(job.get("exit_code"))]
            for job in jobs
        ],
    )


def show_node_job(cli, args) -> int:
    payload = cli.client.request(
        "GET",
        f"/api/nodes/{encode_segment(args.node_id)}/jobs/{encode_segment(args.job_id)}",
    )
    return cli.output(payload, lambda data: print_fields(data.get("job", {})))


def cancel_node_job(cli, args) -> int:
    payload = cli.client.request(
        "POST",
        f"/api/nodes/{encode_segment(args.node_id)}/jobs/{encode_segment(args.job_id)}/cancel",
    )
    return cli.output(payload, lambda data: print(f"cancelled: {data['cancelled']}"))


def run_job(cli, args) -> int:
    if not args.argv:
        raise CliError("command arguments are required after --", EXIT_USAGE)
    name = args.name if args.name is not None else f"cli-{secrets.token_hex(4)}"
    if not JOB_NAME_PATTERN.fullmatch(name):
        raise CliError(f"invalid job name: {name!r}", EXIT_USAGE)
    body = {
        "name": name,
        "image": args.image,
        "command": args.argv,
        "volumes": list(args.volume),
        "environment": _pairs(args.env, "env"),
        "labels": _pairs(args.label, "label"),
    }
    payload = cli.client.request(
        "POST", f"/api/nodes/{encode_segment(args.node_id)}/jobs", json=body
    )
    job_id = payload["job_id"]
    if not args.wait:
        return cli.output(payload, lambda data: print(data["job_id"]))

    last_state = None

    def on_state(job) -> None:
        nonlocal last_state
        state = job.get("state")
        if state != last_state:
            last_state = state
            print(f"{job_id}: {state}", file=sys.stderr)

    result = cli.client.wait_agent_job(
        args.node_id, job_id, on_state=on_state, include_response=True
    )
    job = result["job"]
    if cli.json:
        print_json(result)
    else:
        print(f"exit_code: {job.get('exit_code')}")
        logs = job.get("logs") or ""
        if logs:
            print(logs, end="" if logs.endswith("\n") else "\n")
    return EXIT_OK if job.get("state") == "succeeded" else EXIT_JOB
