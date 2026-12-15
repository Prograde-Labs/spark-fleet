"""Command group registration."""

from __future__ import annotations

from spark_fleet.cli.commands import (
    auth,
    deployments,
    jobs,
    models,
    nodes,
    recipes,
    status,
)

MODULES = (status, auth, nodes, recipes, deployments, models, jobs)


def register(subparsers) -> None:
    for module in MODULES:
        module.register(subparsers)
