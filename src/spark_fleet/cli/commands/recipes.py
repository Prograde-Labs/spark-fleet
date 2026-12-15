"""Recipe commands."""

from __future__ import annotations

import sys
from pathlib import Path

from spark_fleet.cli.client import encode_segment
from spark_fleet.cli.output import (
    EXIT_ERROR,
    EXIT_OK,
    EXIT_USAGE,
    CliError,
    print_table,
)
from spark_fleet.shared.recipe import RecipeError, parse_recipe_yaml


def register(subparsers) -> None:
    parser = subparsers.add_parser("recipes", help="Manage recipes")
    group = parser.add_subparsers(dest="recipes_command", required=True)

    command = group.add_parser("list", help="List recipes")
    command.set_defaults(func=list_recipes)

    command = group.add_parser("show", help="Show a recipe YAML file")
    command.add_argument("name")
    command.set_defaults(func=show_recipe)

    command = group.add_parser("validate", help="Validate a recipe file or stdin")
    command.add_argument("file")
    command.set_defaults(func=validate_recipe)

    command = group.add_parser("put", help="Create or replace a recipe")
    command.add_argument("name")
    command.add_argument("file")
    command.set_defaults(func=put_recipe)

    command = group.add_parser("delete", help="Delete a recipe")
    command.add_argument("name")
    command.set_defaults(func=delete_recipe)

    command = group.add_parser("swap-model", help="Change a recipe's model")
    command.add_argument("name")
    command.add_argument("--repo", required=True)
    command.add_argument("--served-name")
    command.add_argument("--revision")
    command.add_argument("--apply", action="store_true")
    command.set_defaults(func=swap_model)


def _read_text(path: str) -> str:
    try:
        if path == "-":
            return sys.stdin.read()
        return Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise CliError(f"could not read {path}: {exc}", EXIT_USAGE) from exc


def list_recipes(cli, args) -> int:
    payload = cli.client.request("GET", "/api/recipes")
    return cli.output(payload, lambda data: _render_recipes(data.get("recipes", [])))


def _render_recipes(recipes) -> None:
    print_table(
        ["NAME", "MODE", "RUNTIME", "ROLES", "SERVED NAME", "ERROR"],
        [
            [
                recipe.get("name", ""),
                recipe.get("mode", ""),
                recipe.get("runtime", ""),
                str(recipe.get("roles", "")),
                recipe.get("servedName") or "-",
                recipe.get("error") or "-",
            ]
            for recipe in recipes
        ],
    )


def show_recipe(cli, args) -> int:
    payload = cli.client.request(
        "GET", f"/api/recipes/{encode_segment(args.name)}"
    )
    return cli.output(payload, lambda data: print(data.get("yaml", ""), end=""))


def validate_recipe(cli, args) -> int:
    body = {"yaml": _read_text(args.file)}
    payload = cli.client.request("POST", "/api/recipes/validate", json=body)
    return cli.output(payload, _render_validation)


def _render_validation(data) -> None:
    name = data.get("recipe", {}).get("metadata", {}).get("name", "")
    print(f"recipe: {name}")
    print_table(
        ["ROLE", "NODE", "CONTAINER"],
        [
            [item.get("role", ""), item.get("node", ""), item.get("containerName", "")]
            for item in data.get("rendered", [])
        ],
    )


def put_recipe(cli, args) -> int:
    body = {"yaml": _read_text(args.file)}
    payload = cli.client.request(
        "PUT", f"/api/recipes/{encode_segment(args.name)}", json=body
    )
    return cli.output(payload, lambda data: print(data.get("name", "")))


def delete_recipe(cli, args) -> int:
    if not cli.confirm(f"Delete recipe {args.name}"):
        return EXIT_OK
    payload = cli.client.request(
        "DELETE", f"/api/recipes/{encode_segment(args.name)}"
    )
    return cli.output(payload, lambda data: print(data["deleted"]))


def swap_model(cli, args) -> int:
    served = args.served_name
    if served is None:
        existing = cli.client.request(
            "GET", f"/api/recipes/{encode_segment(args.name)}"
        )
        try:
            recipe = parse_recipe_yaml(existing.get("yaml", ""))
        except (RecipeError, AttributeError) as exc:
            raise CliError(
                f"could not read served name from recipe: {exc}", EXIT_ERROR
            ) from exc
        if recipe.spec.model is None:
            raise CliError("recipe has no model", EXIT_ERROR)
        served = recipe.spec.model.served_name
    body = {"repo": args.repo, "servedName": served, "apply": bool(args.apply)}
    if args.revision is not None:
        body["revision"] = args.revision
    payload = cli.client.request(
        "POST", f"/api/recipes/{encode_segment(args.name)}/swap-model", json=body
    )
    return cli.output(
        payload, lambda data: print(data.get("diff") or data.get("yaml", ""))
    )
