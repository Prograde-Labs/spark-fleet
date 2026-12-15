"""Import plan and apply commands."""

from __future__ import annotations

from spark_fleet.cli.output import EXIT_USAGE, CliError, print_table


def register(subparsers) -> None:
    parser = subparsers.add_parser("import", help="Import recipes from old controllers")
    group = parser.add_subparsers(dest="import_command", required=True)

    command = group.add_parser("plan", help="Preview an import")
    command.add_argument("--source", action="append", default=[], required=True)
    command.set_defaults(func=import_plan)

    command = group.add_parser("apply", help="Apply an import")
    command.add_argument("--source", action="append", default=[], required=True)
    command.set_defaults(func=import_apply)


def _sources(values) -> list[dict[str, str]]:
    sources = []
    for item in values:
        node_id, separator, url = item.partition("=")
        if not separator or not node_id or not url:
            raise CliError(
                f"invalid --source {item!r} (expected NODE_ID=URL)", EXIT_USAGE
            )
        sources.append({"nodeId": node_id, "url": url})
    return sources


def import_plan(cli, args) -> int:
    payload = cli.client.request(
        "POST", "/api/import/plan", json={"sources": _sources(args.source)}
    )
    return cli.output(payload, _render_plan)


def _render_plan(data) -> None:
    print_table(
        ["NAME", "DIFF"],
        [
            [proposal.get("name", ""), "yes" if proposal.get("diff") else "no"]
            for proposal in data.get("proposals", [])
        ],
    )
    for proposal in data.get("proposals", []):
        if proposal.get("diff"):
            print(proposal["diff"])
    print_table(
        ["SKIPPED", "REASON"],
        [
            [item.get("name", ""), item.get("reason", "")]
            for item in data.get("skipped", [])
        ],
    )


def import_apply(cli, args) -> int:
    sources = _sources(args.source)
    if not cli.confirm("Apply import plan"):
        return 0
    payload = cli.client.request(
        "POST",
        "/api/import/apply",
        json={"sources": sources, "confirm": True},
    )
    return cli.output(payload, lambda data: print("\n".join(data.get("created", []))))
