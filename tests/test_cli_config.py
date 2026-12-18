"""Tests for CLI configuration and session caching."""

from __future__ import annotations

import argparse
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from spark_fleet.cli.config import (
    DEFAULT_URL,
    CachedSession,
    ConfigError,
    default_config_path,
    delete_session,
    load_settings,
    normalize_url,
    read_session,
    session_path,
    write_session,
)


def _args(**overrides):
    """Build the namespace the CLI parser would produce, with defaults overridden."""
    values = {
        "url": None,
        "token": None,
        "password": None,
        "timeout": None,
        "wait_timeout": None,
        "json": None,
        "yes": None,
        "config": None,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def test_normalize_url_adds_scheme_and_strips_slash():
    assert normalize_url("127.0.0.1:8091/") == "http://127.0.0.1:8091"


def test_normalize_url_keeps_https_and_path():
    assert normalize_url("https://fleet.example/api/") == "https://fleet.example/api"


def test_normalize_url_rejects_bad_scheme():
    with pytest.raises(ConfigError):
        normalize_url("ftp://fleet.example")


def test_settings_precedence(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('url = "http://toml"\ntimeout = 9\njson = true\n', encoding="utf-8")
    args = argparse.Namespace(
        url="http://flag",
        token=None,
        password=None,
        timeout=None,
        wait_timeout=None,
        json=None,
        yes=None,
        config=str(config),
    )
    environ = {
        "SPARK_FLEET_CONTROLLER_URL": "http://env",
        "SPARK_FLEET_AGENT_TOKEN": "env-token",
    }

    settings = load_settings(args, environ=environ)

    assert settings.url == "http://flag"
    assert settings.token == "env-token"
    assert settings.timeout == 9.0
    assert settings.json is True
    assert settings.session_file == session_path(environ)


def test_defaults(tmp_path):
    args = argparse.Namespace(
        url=None,
        token=None,
        password=None,
        timeout=None,
        wait_timeout=None,
        json=None,
        yes=None,
        config=None,
    )
    environ = {"XDG_CONFIG_HOME": str(tmp_path)}

    settings = load_settings(args, environ=environ)

    assert settings.url == DEFAULT_URL
    assert settings.config_path == default_config_path(environ)
    assert settings.session_file == session_path(environ)
    assert settings.token is None
    assert settings.password is None
    assert settings.timeout == 30.0
    assert settings.wait_timeout == 1800.0
    assert settings.json is False
    assert settings.yes is False


def test_unknown_config_key_is_rejected(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text("bogus = 1\n", encoding="utf-8")
    args = argparse.Namespace(
        url=None, token=None, password=None, timeout=None, wait_timeout=None,
        json=None, yes=None, config=str(config),
    )

    with pytest.raises(ConfigError, match="unknown config keys"):
        load_settings(args, environ={})


def test_wrong_config_type_is_rejected(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('json = "yes"\n', encoding="utf-8")
    args = argparse.Namespace(
        url=None, token=None, password=None, timeout=None, wait_timeout=None,
        json=None, yes=None, config=str(config),
    )

    with pytest.raises(ConfigError, match="json"):
        load_settings(args, environ={})


def test_session_round_trip_and_permissions(tmp_path):
    path = tmp_path / "session.json"
    session = CachedSession(cookie="c", csrf="s", expires_at=time.time() + 60)

    write_session("http://controller", session, path)
    assert read_session("http://controller", path) == session
    assert path.stat().st_mode & 0o777 == 0o600

    write_session("http://other", session, path)
    assert read_session("http://other", path) == session

    delete_session("http://controller", path)
    assert read_session("http://controller", path) is None
    assert read_session("http://other", path) == session


def test_expired_session_is_ignored(tmp_path):
    path = tmp_path / "session.json"
    write_session(
        "http://controller",
        CachedSession(cookie="c", csrf="s", expires_at=time.time() - 1),
        path,
    )
    assert read_session("http://controller", path) is None


def test_corrupt_session_is_ignored(tmp_path):
    path = tmp_path / "session.json"
    path.write_text("not json", encoding="utf-8")
    assert read_session("http://controller", path) is None


def test_unknown_config_key_error_names_keys(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text("url = \"http://x\"\nalpha = 1\nbeta = 2\n", encoding="utf-8")
    args = argparse.Namespace(
        url=None, token=None, password=None, timeout=None, wait_timeout=None,
        json=None, yes=None, config=str(config),
    )
    with pytest.raises(ConfigError) as excinfo:
        load_settings(args, environ={})
    assert "alpha" in str(excinfo.value)
    assert "beta" in str(excinfo.value)


def test_non_finite_timeout_is_rejected(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text("timeout = inf\n", encoding="utf-8")

    with pytest.raises(ConfigError, match="timeout"):
        load_settings(_args(config=str(config)), environ={})


def test_non_finite_wait_timeout_is_rejected(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text("wait_timeout = nan\n", encoding="utf-8")

    with pytest.raises(ConfigError, match="wait_timeout"):
        load_settings(_args(config=str(config)), environ={})


def test_missing_explicit_config_flag_is_rejected(tmp_path):
    missing = tmp_path / "nope.toml"

    with pytest.raises(ConfigError, match="config file not found"):
        load_settings(_args(config=str(missing)), environ={})


def test_missing_explicit_config_env_is_rejected(tmp_path):
    missing = tmp_path / "nope.toml"

    with pytest.raises(ConfigError, match="config file not found"):
        load_settings(_args(config=None), environ={"SPARK_FLEET_CONFIG": str(missing)})


def test_explicit_config_directory_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="not a regular file"):
        load_settings(_args(config=str(tmp_path)), environ={})


def test_absent_default_config_is_allowed(tmp_path):
    settings = load_settings(_args(), environ={"XDG_CONFIG_HOME": str(tmp_path)})

    assert settings.url == DEFAULT_URL
    assert settings.config_path == default_config_path({"XDG_CONFIG_HOME": str(tmp_path)})


def test_concurrent_writes_keep_every_session(tmp_path):
    path = tmp_path / "session.json"
    expires_at = time.time() + 60
    urls = [f"http://controller-{index}" for index in range(24)]

    def write(url: str) -> None:
        name = url.rsplit("-", 1)[1]
        write_session(
            url,
            CachedSession(cookie=f"cookie-{name}", csrf=f"csrf-{name}", expires_at=expires_at),
            path,
        )

    with ThreadPoolExecutor(max_workers=len(urls)) as pool:
        list(pool.map(write, urls))

    for index, url in enumerate(urls):
        assert read_session(url, path) == CachedSession(
            cookie=f"cookie-{index}", csrf=f"csrf-{index}", expires_at=expires_at
        )
    assert path.stat().st_mode & 0o777 == 0o600


def test_empty_explicit_config_flag_is_rejected():
    with pytest.raises(ConfigError, match="config path must not be empty"):
        load_settings(_args(config=""), environ={})


def test_empty_explicit_config_env_is_rejected():
    with pytest.raises(ConfigError, match="config path must not be empty"):
        load_settings(_args(config=None), environ={"SPARK_FLEET_CONFIG": ""})


def test_empty_config_flag_does_not_fall_through_to_environment(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('url = "http://from-if-we-fell-through"\n', encoding="utf-8")

    with pytest.raises(ConfigError, match="config path must not be empty"):
        load_settings(_args(config=""), environ={"SPARK_FLEET_CONFIG": str(config)})
