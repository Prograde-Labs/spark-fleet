"""Command group registration."""

from __future__ import annotations

from spark_fleet.cli.commands import auth, nodes, status

MODULES = (status, auth, nodes)


def register(subparsers) -> None:
    for module in MODULES:
        module.register(subparsers)
