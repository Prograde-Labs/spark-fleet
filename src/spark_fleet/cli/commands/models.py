"""Model catalog, download, removal, and model-job commands."""

from __future__ import annotations

import re
import sys

from spark_fleet.cli.client import encode_path, encode_segment
from spark_fleet.cli.output import (
    EXIT_JOB,
    EXIT_OK,
    EXIT_USAGE,
    CliError,
    print_fields,
    print_json,
    print_table,
)
from spark_fleet.shared.recipe import REPO_PATTERN


def register(subparsers) -> None:
    parser = subparsers.add_parser("models", help="Manage the model cache")
    group = parser.add_subparsers(dest="models_command", required=True)

    command = group.add_parser("list", help="List models on every node")
    command.set_defaults(func=list_models)

    command = group.add_parser("download", help="Download a model to nodes")
    command.add_argument("repo")
    command.add_argument("--node", action="append", default=[], required=True)
    command.add_argument("--root")
    command.add_argument("--revision")
    command.add_argument("--allow-pattern", action="append", default=[])
    command.add_argument("--wait", action="store_true")
    command.set_defaults(func=download_model)

    command = group.add_parser("remove", help="Remove a model from a node")
    command.add_argument("repo")
    command.add_argument("--node", required=True)
    command.add_argument("--root")
    command.set_defaults(func=remove_model)

    jobs = group.add_parser("jobs", help="Manage model download jobs")
    jobs_group = jobs.add_subparsers(dest="jobs_command", required=True)
    command = jobs_group.add_parser("list")
    command.add_argument("--node")
    command.set_defaults(func=list_model_jobs)
    command = jobs_group.add_parser("show")
    command.add_argument("node_id")
    command.add_argument("job_id")
    command.set_defaults(func=show_model_job)
    command = jobs_group.add_parser("cancel")
    command.add_argument("node_id")
    command.add_argument("job_id")
    command.set_defaults(func=cancel_model_job)


def list_models(cli, args) -> int:
    payload = cli.client.request("GET", "/api/models")
    return cli.output(payload, lambda data: _render_models(data.get("nodes", [])))


def _render_models(nodes) -> None:
    for node in nodes:
        print(f"Node {node.get('node_id')}:")
        if node.get("error"):
            print(f"  error: {node['error']}")
            continue
        catalog = node.get("models", {})
        print_table(
            ["REPO", "CACHED", "PARTIAL", "SIZE", "ERROR"],
            [
                [
                    model.get("repo", ""),
                    str(bool(model.get("cached"))),
                    str(bool(model.get("partial"))),
                    str(model.get("size_bytes", "")),
                    model.get("error") or "-",
                ]
                for model in catalog.get("models", [])
            ],
        )


def _render_download(data) -> None:
    for job in data.get("jobs", []):
        print(f"{job.get('node_id')}: {job.get('job_id')}")
    for error in data.get("errors", []):
        print(f"{error.get('node_id')}: {error.get('error')}", file=sys.stderr)


def download_model(cli, args) -> int:
    body = {"repo": args.repo, "nodes": list(args.node)}
    if args.root is not None:
        body["root"] = args.root
    if args.revision is not None:
        body["revision"] = args.revision
    if args.allow_pattern:
        body["allowPatterns"] = list(args.allow_pattern)
    payload = cli.client.request("POST", "/api/models/download", json=body)
    if not args.wait:
        return cli.output(payload, _render_download)

    submission_errors = payload.get("errors", [])
    errors = list(submission_errors)
    finished = []
    for item in payload.get("jobs", []):
        last = {"state": None}

        def on_state(job, node_id=item["node_id"], last=last) -> None:
            state = job.get("state")
            if state != last["state"]:
                last["state"] = state
                print(f"{node_id}: {state}", file=sys.stderr)

        try:
            job = cli.client.wait_model_job(
                item["node_id"], item["job_id"], on_state=on_state
            )
        except CliError as exc:
            if exc.exit_code != EXIT_JOB:
                raise
            errors.append({"node_id": item["node_id"], "error": str(exc)})
            print(f"{item['node_id']}: {exc}", file=sys.stderr)
            continue
        finished.append({"node_id": item["node_id"], "job": job})
    if cli.json:
        print_json({"jobs": finished, "errors": errors})
    else:
        for item in finished:
            print(f"{item['node_id']}: {item['job'].get('state')}")
        for error in submission_errors:
            print(f"{error.get('node_id')}: {error.get('error')}", file=sys.stderr)
    failed = bool(errors) or any(
        item["job"].get("state") != "succeeded" for item in finished
    )
    return EXIT_JOB if failed else EXIT_OK


def remove_model(cli, args) -> int:
    if not re.fullmatch(REPO_PATTERN, args.repo):
        raise CliError("invalid model repository", EXIT_USAGE)
    if not cli.confirm(f"Remove model {args.repo} from node {args.node}"):
        return EXIT_OK
    params = {"node_id": args.node, "confirm": "true"}
    if args.root is not None:
        params["root"] = args.root
    payload = cli.client.request(
        "DELETE", f"/api/models/{encode_path(args.repo)}", params=params
    )
    return cli.output(payload, lambda data: print(data["removed"]))


def list_model_jobs(cli, args) -> int:
    params = {"node_id": args.node} if args.node is not None else None
    payload = cli.client.request("GET", "/api/models/jobs", params=params)
    return cli.output(payload, lambda data: _render_model_jobs(data.get("nodes", [])))


def _render_model_jobs(nodes) -> None:
    for node in nodes:
        print(f"Node {node.get('node_id')}:")
        if node.get("error"):
            print(f"  error: {node['error']}")
            continue
        print_table(
            ["JOB", "REPO", "STATE", "BYTES", "FILES", "ERROR"],
            [
                [
                    job.get("id", ""),
                    job.get("repo", ""),
                    job.get("state", ""),
                    f"{job.get('bytes_done', 0)}/{job.get('bytes_total', '?')}",
                    f"{job.get('files_done', 0)}/{job.get('files_total', '?')}",
                    job.get("error") or "-",
                ]
                for job in node.get("jobs", [])
            ],
        )


def show_model_job(cli, args) -> int:
    payload = cli.client.request(
        "GET",
        f"/api/models/jobs/{encode_segment(args.node_id)}/{encode_segment(args.job_id)}",
    )
    return cli.output(payload, lambda data: print_fields(data.get("job", {})))


def cancel_model_job(cli, args) -> int:
    payload = cli.client.request(
        "POST",
        f"/api/models/jobs/{encode_segment(args.node_id)}/{encode_segment(args.job_id)}/cancel",
    )
    return cli.output(payload, lambda data: print(f"cancelled: {data['cancelled']}"))
