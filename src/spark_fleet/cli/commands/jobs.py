"""Controller lifecycle job commands."""

from __future__ import annotations

import sys

from spark_fleet.cli.client import encode_segment
from spark_fleet.cli.output import (
    EXIT_JOB,
    EXIT_OK,
    print_fields,
    print_json,
    print_table,
)


def register(subparsers) -> None:
    parser = subparsers.add_parser("jobs", help="Manage controller jobs")
    group = parser.add_subparsers(dest="jobs_command", required=True)

    command = group.add_parser("list", help="List recent jobs")
    command.add_argument("--limit", type=int, default=100)
    command.set_defaults(func=list_jobs)

    command = group.add_parser("show", help="Show a job and its events")
    command.add_argument("job_id")
    command.set_defaults(func=show_job)

    command = group.add_parser("wait", help="Wait for a job to finish")
    command.add_argument("job_id")
    command.set_defaults(func=wait_job)

    command = group.add_parser("cancel", help="Cancel a job")
    command.add_argument("job_id")
    command.set_defaults(func=cancel_job)


def _emit_event(event) -> None:
    print(
        f"{event.get('phase') or '-'} {event.get('level', 'info')} "
        f"{event.get('message', '')}",
        file=sys.stderr,
    )


def list_jobs(cli, args) -> int:
    payload = cli.client.request("GET", "/api/jobs", params={"limit": args.limit})
    return cli.output(payload, lambda data: _render_jobs(data.get("jobs", [])))


def _render_jobs(jobs) -> None:
    print_table(
        ["ID", "KIND", "STATUS", "DEPLOYMENT", "CREATED"],
        [
            [
                job.get("id", ""),
                job.get("kind", ""),
                job.get("status", ""),
                job.get("deployment_id") or "-",
                str(job.get("created_at", "")),
            ]
            for job in jobs
        ],
    )


def show_job(cli, args) -> int:
    payload = cli.client.request("GET", f"/api/jobs/{encode_segment(args.job_id)}")
    return cli.output(payload, _render_job)


def _render_job(data) -> None:
    print_fields(data.get("job", {}))
    print_table(
        ["ID", "TS", "LEVEL", "PHASE", "MESSAGE"],
        [
            [
                str(event.get("id", "")),
                str(event.get("ts", "")),
                event.get("level", ""),
                event.get("phase") or "-",
                event.get("message", ""),
            ]
            for event in data.get("events", [])
        ],
    )


def wait_job(cli, args) -> int:
    payload = cli.client.wait_job(
        args.job_id, on_event=_emit_event, include_response=True
    )
    status = payload["job"]["status"]
    if cli.json:
        print_json(payload)
    else:
        print(status)
    return EXIT_OK if status == "succeeded" else EXIT_JOB


def cancel_job(cli, args) -> int:
    payload = cli.client.request(
        "POST", f"/api/jobs/{encode_segment(args.job_id)}/cancel"
    )
    return cli.output(payload, lambda data: print(f"cancelled: {data['cancelled']}"))
