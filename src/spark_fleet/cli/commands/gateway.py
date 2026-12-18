"""Gateway model listing."""

from __future__ import annotations

from spark_fleet.cli.output import print_table


def register(subparsers) -> None:
    parser = subparsers.add_parser("gateway", help="Inspect the inference gateway")
    group = parser.add_subparsers(dest="gateway_command", required=True)
    command = group.add_parser("models", help="List gateway models")
    command.set_defaults(func=list_gateway_models)


def list_gateway_models(cli, args) -> int:
    payload = cli.client.request("GET", "/v1/models")
    return cli.output(
        payload,
        lambda data: print_table(
            ["ID", "OBJECT"],
            [[item.get("id", ""), item.get("object", "")] for item in data.get("data", [])],
        ),
    )
