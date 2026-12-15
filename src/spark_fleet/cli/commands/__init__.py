"""Command group registration."""

from __future__ import annotations

from spark_fleet.cli.commands import (
    auth,
    deployments,
    events,
    gateway,
    import_,
    jobs,
    metrics,
    models,
    nodes,
    recipes,
    settings,
    status,
)

MODULES = (
    status,
    auth,
    nodes,
    recipes,
    deployments,
    models,
    jobs,
    metrics,
    settings,
    gateway,
    events,
    import_,
)


def register(subparsers) -> None:
    for module in MODULES:
        module.register(subparsers)
