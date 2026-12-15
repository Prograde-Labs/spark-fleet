"""Command group registration."""

from __future__ import annotations

from spark_fleet.cli.commands import auth, status

MODULES = (status, auth)


def register(subparsers) -> None:
    for module in MODULES:
        module.register(subparsers)
