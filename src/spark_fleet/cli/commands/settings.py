"""Controller settings commands."""

from __future__ import annotations

from spark_fleet.cli.client import encode_segment
from spark_fleet.cli.output import print_table


def register(subparsers) -> None:
    parser = subparsers.add_parser("settings", help="Read and write controller settings")
    group = parser.add_subparsers(dest="settings_command", required=True)

    command = group.add_parser("list", help="List settings")
    command.set_defaults(func=list_settings)

    command = group.add_parser("set", help="Set a setting")
    command.add_argument("key")
    command.add_argument("value")
    command.set_defaults(func=set_setting)


def list_settings(cli, args) -> int:
    payload = cli.client.request("GET", "/api/settings")
    return cli.output(
        payload,
        lambda data: print_table(
            ["KEY", "VALUE"], [[key, value] for key, value in data.get("settings", {}).items()]
        ),
    )


def set_setting(cli, args) -> int:
    payload = cli.client.request(
        "PUT",
        f"/api/settings/{encode_segment(args.key)}",
        json={"value": args.value},
    )
    return cli.output(
        payload, lambda data: print(f"{data.get('key')} = {data.get('value')}")
    )
