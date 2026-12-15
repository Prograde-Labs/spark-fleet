"""`login`, `logout`, and `doctor`."""

from __future__ import annotations

from typing import Any

from spark_fleet.cli.config import read_session
from spark_fleet.cli.output import EXIT_USAGE, CliError


def register(subparsers) -> None:
    parser = subparsers.add_parser("login", help="Log in with the UI password")
    parser.set_defaults(func=login)
    parser = subparsers.add_parser("logout", help="Log out and clear the cached session")
    parser.set_defaults(func=logout)
    parser = subparsers.add_parser("doctor", help="Show controller and auth status")
    parser.set_defaults(func=doctor)


def login(cli, args) -> int:
    if not cli.settings.password:
        raise CliError("--password or SPARK_FLEET_UI_PASSWORD is required", EXIT_USAGE)
    cli.client.login(cli.settings.password)
    return cli.output({"authenticated": True}, lambda data: print("logged in"))


def logout(cli, args) -> int:
    cli.client.logout()
    return cli.output({"authenticated": False}, lambda data: print("logged out"))


def doctor(cli, args) -> int:
    health = cli.client.request("GET", "/health")
    config = cli.client.request("GET", "/api/config")
    session = cli.client.request("GET", "/api/session")
    cached = read_session(cli.settings.url, cli.settings.session_file)
    data = {
        "url": cli.settings.url,
        "auth": cli.client.auth_mode,
        "health": health,
        "config": config,
        "session": session,
        "config_path": str(cli.settings.config_path),
        "session_expires_at": cached.expires_at if cached else None,
    }
    return cli.output(data, _render_doctor)


def _render_doctor(data: dict[str, Any]) -> None:
    print(f"Controller: {data['url']}")
    print(f"Health: {data['health'].get('status', 'unknown')}")
    print(f"Auth mode: {data['auth']}")
    print(f"Login enabled: {data['config'].get('authEnabled')}")
    print(f"Config: {data['config_path']}")
    expires = data["session_expires_at"]
    print(f"Session: {'expires_at=' + str(expires) if expires else 'none'}")
