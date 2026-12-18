"""Node and inference metric commands."""

from __future__ import annotations

from spark_fleet.cli.client import encode_segment
from spark_fleet.cli.output import print_fields


def register(subparsers) -> None:
    parser = subparsers.add_parser("metrics", help="Read telemetry")
    group = parser.add_subparsers(dest="metrics_command", required=True)

    command = group.add_parser("node", help="Show node metrics")
    command.add_argument("node_id")
    command.add_argument("--since", type=float)
    command.add_argument("--until", type=float)
    command.add_argument("--limit", type=int, default=1000)
    command.set_defaults(func=node_metrics)

    command = group.add_parser("inference", help="Show deployment inference metrics")
    command.add_argument("deployment_id")
    command.add_argument("--since", type=float)
    command.add_argument("--until", type=float)
    command.set_defaults(func=inference_metrics)


def _window(args) -> dict:
    params = {}
    if args.since is not None:
        params["since"] = args.since
    if args.until is not None:
        params["until"] = args.until
    return params


def node_metrics(cli, args) -> int:
    params = _window(args)
    params["limit"] = args.limit
    payload = cli.client.request(
        "GET", f"/api/metrics/nodes/{encode_segment(args.node_id)}", params=params
    )
    return cli.output(payload, _render_node_metrics)


def _render_node_metrics(data) -> None:
    print_fields(data.get("latest", {}))
    print(f"series: {len(data.get('series', {}))}")


def inference_metrics(cli, args) -> int:
    payload = cli.client.request(
        "GET",
        f"/api/metrics/inference/{encode_segment(args.deployment_id)}",
        params=_window(args),
    )
    return cli.output(payload, _render_inference_metrics)


def _render_inference_metrics(data) -> None:
    print_fields(data.get("totals", {}))
    print(f"series: {len(data.get('series', []))}")
