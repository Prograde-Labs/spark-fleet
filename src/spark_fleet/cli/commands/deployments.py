"""Deployment commands and the `deploy` shortcut."""

from __future__ import annotations

import json
import sys

from spark_fleet.cli.client import encode_segment
from spark_fleet.cli.output import (
    EXIT_ERROR,
    EXIT_JOB,
    EXIT_OK,
    CliError,
    print_fields,
    print_json,
    print_table,
)


def register(subparsers) -> None:
    parser = subparsers.add_parser("deployments", help="Manage deployments")
    group = parser.add_subparsers(dest="deployments_command", required=True)

    command = group.add_parser("list", help="List deployments")
    command.set_defaults(func=list_deployments)

    command = group.add_parser("show", help="Show one deployment")
    command.add_argument("deployment_id")
    command.set_defaults(func=show_deployment)

    command = group.add_parser("create", help="Create a deployment from a recipe")
    command.add_argument("--recipe", required=True)
    command.add_argument("--name")
    command.set_defaults(func=create_deployment)

    command = group.add_parser("load", help="Load a deployment")
    command.add_argument("deployment_id")
    command.add_argument("--primary", action="store_true")
    command.add_argument("--wait", action="store_true")
    command.set_defaults(func=load_deployment)

    command = group.add_parser("unload", help="Unload a deployment")
    command.add_argument("deployment_id")
    command.add_argument("--wait", action="store_true")
    command.set_defaults(func=unload_deployment)

    command = group.add_parser("redeploy", help="Redeploy a deployment")
    command.add_argument("deployment_id")
    command.add_argument("--primary", action="store_true")
    command.add_argument("--wait", action="store_true")
    command.set_defaults(func=redeploy_deployment)

    command = group.add_parser("primary", help="Mark a loaded deployment primary")
    command.add_argument("deployment_id")
    command.set_defaults(func=set_primary)

    command = group.add_parser("delete", help="Delete a deployment")
    command.add_argument("deployment_id")
    command.set_defaults(func=delete_deployment)

    command = group.add_parser("logs", help="Show role logs")
    command.add_argument("deployment_id")
    command.add_argument("role")
    command.add_argument("--tail", type=int, default=200)
    command.add_argument("--follow", action="store_true")
    command.set_defaults(func=role_logs)

    command = subparsers.add_parser(
        "deploy", help="Create a deployment from a recipe and load it"
    )
    command.add_argument("recipe")
    command.add_argument("--name")
    command.add_argument("--primary", action="store_true")
    command.add_argument("--wait", action="store_true")
    command.set_defaults(func=deploy)


def _emit_event(event) -> None:
    print(
        f"{event.get('phase') or '-'} {event.get('level', 'info')} "
        f"{event.get('message', '')}",
        file=sys.stderr,
    )


def _wait(cli, payload, wait: bool) -> int:
    job_id = payload.get("job_id") if isinstance(payload, dict) else None
    if not isinstance(job_id, str) or not job_id:
        raise CliError("controller did not return a job id", EXIT_ERROR)
    if not wait:
        return cli.output(payload, lambda data: print(data["job_id"]))
    payload = cli.client.wait_job(job_id, on_event=_emit_event, include_response=True)
    job = payload["job"]
    if cli.json:
        print_json(payload)
    else:
        print(job["status"])
        if job.get("error"):
            print(job["error"], file=sys.stderr)
    return EXIT_OK if job["status"] == "succeeded" else EXIT_JOB


def list_deployments(cli, args) -> int:
    payload = cli.client.request("GET", "/api/deployments")
    return cli.output(payload, lambda data: _render_deployments(data.get("deployments", [])))


def _render_deployments(items) -> None:
    print_table(
        ["ID", "NAME", "RECIPE", "STATUS", "PRIMARY", "STALE"],
        [
            [
                item["deployment"].get("id", ""),
                item["deployment"].get("name", ""),
                item["deployment"].get("recipe_name", ""),
                item["deployment"].get("status", ""),
                str(bool(item["deployment"].get("is_primary"))),
                str(bool(item.get("stale"))),
            ]
            for item in items
        ],
    )


def show_deployment(cli, args) -> int:
    payload = cli.client.request(
        "GET", f"/api/deployments/{encode_segment(args.deployment_id)}"
    )
    return cli.output(payload, _render_deployment)


def _render_deployment(data) -> None:
    print_fields(data.get("deployment", {}))
    print_table(
        ["ROLE", "NODE", "CLASS", "STATUS", "CONTAINER"],
        [
            [
                role.get("role_name", ""),
                role.get("node_id", ""),
                role.get("class", ""),
                role.get("status", ""),
                (role.get("container_id") or "-")[:12],
            ]
            for role in data.get("roles", [])
        ],
    )


def create_deployment(cli, args) -> int:
    body = {"recipe": args.recipe}
    if args.name is not None:
        body["name"] = args.name
    payload = cli.client.request("POST", "/api/deployments", json=body)
    return cli.output(payload, lambda data: print(data["deployment"]["id"]))


def load_deployment(cli, args) -> int:
    payload = cli.client.request(
        "POST",
        f"/api/deployments/{encode_segment(args.deployment_id)}/load",
        json={"primary": bool(args.primary)},
    )
    return _wait(cli, payload, args.wait)


def unload_deployment(cli, args) -> int:
    payload = cli.client.request(
        "POST", f"/api/deployments/{encode_segment(args.deployment_id)}/unload"
    )
    return _wait(cli, payload, args.wait)


def redeploy_deployment(cli, args) -> int:
    payload = cli.client.request(
        "POST",
        f"/api/deployments/{encode_segment(args.deployment_id)}/redeploy",
        json={"primary": bool(args.primary)},
    )
    return _wait(cli, payload, args.wait)


def set_primary(cli, args) -> int:
    payload = cli.client.request(
        "POST", f"/api/deployments/{encode_segment(args.deployment_id)}/primary"
    )
    return cli.output(payload, lambda data: print(data["primary"]))


def delete_deployment(cli, args) -> int:
    if not cli.confirm(f"Delete deployment {args.deployment_id}"):
        return EXIT_OK
    payload = cli.client.request(
        "DELETE", f"/api/deployments/{encode_segment(args.deployment_id)}"
    )
    return cli.output(payload, lambda data: print(data["deleted"]))


def role_logs(cli, args) -> int:
    path = (
        f"/api/deployments/{encode_segment(args.deployment_id)}"
        f"/roles/{encode_segment(args.role)}/logs"
    )
    params = {"tail": args.tail}
    if args.follow:
        for line in cli.client.stream(f"{path}/stream", params=params):
            if cli.json:
                print(json.dumps({"line": line}, sort_keys=True), flush=True)
            else:
                print(line, flush=True)
        return EXIT_OK
    payload = cli.client.request("GET", path, params=params)
    return cli.output(payload, lambda data: print(data.get("logs", "")))


def deploy(cli, args) -> int:
    body = {"recipe": args.recipe}
    if args.name is not None:
        body["name"] = args.name
    try:
        created = cli.client.request("POST", "/api/deployments", json=body)
    except CliError as exc:
        if exc.status == 409:
            raise CliError(
                f"{exc}; use `spark-fleet deployments load` or `redeploy`",
                EXIT_ERROR,
                status=409,
            ) from exc
        raise
    deployment_id = created["deployment"]["id"]
    loaded = cli.client.request(
        "POST",
        f"/api/deployments/{encode_segment(deployment_id)}/load",
        json={"primary": bool(args.primary)},
    )
    return _wait(cli, loaded, args.wait)
