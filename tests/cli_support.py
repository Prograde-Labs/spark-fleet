"""Shared helpers for CLI tests."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import httpx

from spark_fleet.cli.client import ControllerClient
from spark_fleet.cli.config import Settings
from spark_fleet.cli.main import Cli


def make_settings(
    tmp_path: Path, *, token=None, password=None, wait_timeout=5.0
) -> Settings:
    return Settings(
        url="http://controller.test",
        token=token,
        password=password,
        timeout=5.0,
        wait_timeout=wait_timeout,
        json=False,
        yes=False,
        config_path=tmp_path / "config.toml",
        session_file=tmp_path / "session.json",
    )


def make_cli(
    handler,
    tmp_path: Path,
    *,
    json_mode=False,
    yes=False,
    tty=False,
    token=None,
    password=None,
    wait_timeout=5.0,
) -> Cli:
    settings = replace(
        make_settings(
            tmp_path, token=token, password=password, wait_timeout=wait_timeout
        ),
        json=json_mode,
        yes=yes,
    )
    client = ControllerClient(settings, transport=httpx.MockTransport(handler))
    return Cli(settings=settings, client=client, json=json_mode, yes=yes, tty=tty)
