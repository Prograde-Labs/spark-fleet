"""CLI entry point: global flags, dispatch, and error handling."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from spark_fleet.cli import commands
from spark_fleet.cli.client import ControllerClient
from spark_fleet.cli.config import ConfigError, Settings, load_settings
from spark_fleet.cli.output import (
    EXIT_OK,
    EXIT_USAGE,
    CliError,
    confirm,
    print_error,
    print_json,
)


@dataclass
class Cli:
    settings: Settings
    client: ControllerClient
    json: bool
    yes: bool
    tty: bool

    def output(self, data: Any, render: Callable[[Any], None]) -> int:
        if self.json:
            print_json(data)
        else:
            render(data)
        return EXIT_OK

    def confirm(self, action: str) -> bool:
        return confirm(
            action,
            assume_yes=self.yes,
            json_mode=self.json,
            is_tty=self.tty,
        )


class _ArgumentParser(argparse.ArgumentParser):
    def __init__(self, *args, argv_after_separator: bool = False, **kwargs):
        super().__init__(*args, **kwargs)
        self._argv_after_separator = argv_after_separator

    def parse_known_args(self, args=None, namespace=None):
        if not self._argv_after_separator:
            return super().parse_known_args(args, namespace)

        # Parse only CLI options and positionals before --; preserve the job argv verbatim.
        args = list(sys.argv[1:] if args is None else args)
        end = args.index("--") if "--" in args else len(args)
        parsed, unknown = super().parse_known_args(args[:end], namespace)
        parsed.argv = args[end + 1 :]
        return parsed, unknown


def build_parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(
        prog="spark-fleet", description="Manage a spark-fleet controller."
    )
    parser.add_argument("--url", default=None, help="controller base URL")
    parser.add_argument("--token", default=None, help="agent bearer token")
    parser.add_argument("--password", default=None, help="UI password")
    parser.add_argument("--json", action="store_true", default=None, help="emit JSON")
    parser.add_argument("--yes", action="store_true", default=None, help="skip prompts")
    parser.add_argument("--timeout", type=float, default=None, help="HTTP timeout seconds")
    parser.add_argument(
        "--wait-timeout", type=float, default=None, help="job wait bound seconds"
    )
    parser.add_argument("--config", default=None, help="config.toml path")
    subparsers = parser.add_subparsers(dest="group", required=True)
    commands.register(subparsers)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        settings = load_settings(args)
    except ConfigError as exc:
        print_error(
            str(exc), status=EXIT_USAGE, json_mode=bool(getattr(args, "json", False))
        )
        return EXIT_USAGE
    except OSError as exc:
        print_error(str(exc), status=EXIT_USAGE, json_mode=bool(getattr(args, "json", False)))
        return EXIT_USAGE

    try:
        client = ControllerClient(settings)
    except OSError as exc:
        print_error(str(exc), status=EXIT_USAGE, json_mode=settings.json)
        return EXIT_USAGE
    cli = Cli(
        settings=settings,
        client=client,
        json=settings.json,
        yes=settings.yes,
        tty=sys.stdin.isatty(),
    )
    try:
        return args.func(cli, args)
    except CliError as exc:
        print_error(str(exc), status=exc.exit_code, json_mode=cli.json)
        return exc.exit_code
    except OSError as exc:
        print_error(str(exc), status=EXIT_USAGE, json_mode=cli.json)
        return EXIT_USAGE
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
