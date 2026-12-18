"""Configuration precedence and the XDG session cache for the CLI."""

from __future__ import annotations

import argparse
import fcntl
import json
import math
import os
import tempfile
import time
import tomllib
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

DEFAULT_URL = "http://127.0.0.1:8091"
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_WAIT_TIMEOUT_SECONDS = 1800.0
CONFIG_FILENAME = "config.toml"
SESSION_FILENAME = "session.json"
_CONFIG_KEYS = {"url", "token", "timeout", "wait_timeout", "json", "yes"}


class ConfigError(ValueError):
    """Raised when CLI configuration is missing or invalid."""


@dataclass(frozen=True)
class Settings:
    url: str
    token: str | None
    password: str | None
    timeout: float
    wait_timeout: float
    json: bool
    yes: bool
    config_path: Path
    session_file: Path


@dataclass(frozen=True)
class CachedSession:
    cookie: str
    csrf: str
    expires_at: float


def _config_home(environ: Mapping[str, str]) -> Path:
    raw = environ.get("XDG_CONFIG_HOME")
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".config"


def default_config_path(environ: Mapping[str, str] | None = None) -> Path:
    environ = os.environ if environ is None else environ
    return _config_home(environ) / "spark-fleet" / CONFIG_FILENAME


def session_path(environ: Mapping[str, str] | None = None) -> Path:
    environ = os.environ if environ is None else environ
    return _config_home(environ) / "spark-fleet" / SESSION_FILENAME


def normalize_url(value: str) -> str:
    if not isinstance(value, str):
        raise ConfigError("controller URL must be a string")
    text = value.strip()
    if not text:
        raise ConfigError("controller URL must not be empty")
    if "://" not in text:
        text = f"http://{text}"
    try:
        parsed = urlparse(text)
        parsed.port
    except ValueError as exc:
        raise ConfigError(f"invalid controller URL: {value!r}") from exc
    if parsed.scheme.lower() not in ("http", "https"):
        raise ConfigError(f"unsupported controller URL scheme: {value!r}")
    if not parsed.hostname:
        raise ConfigError(f"invalid controller URL host: {value!r}")
    if parsed.username or parsed.password:
        raise ConfigError("controller URL must not include credentials")
    if parsed.query or parsed.fragment:
        raise ConfigError("controller URL must not include a query or fragment")
    return f"{parsed.scheme.lower()}://{parsed.netloc}{parsed.path.rstrip('/')}"


def _load_toml(path: Path, *, required: bool = False) -> dict[str, Any]:
    if not path.is_file():
        if required:
            if path.exists():
                raise ConfigError(f"config file is not a regular file: {path}")
            raise ConfigError(f"config file not found: {path}")
        return {}
    try:
        with path.open("rb") as handle:
            data = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ConfigError(f"could not read {path}: {exc}") from exc
    unknown = set(data) - _CONFIG_KEYS
    if unknown:
        raise ConfigError(f"unknown config keys: {', '.join(sorted(unknown))}")
    return data


def _string(value: Any, name: str) -> str:
    if not isinstance(value, str):
        raise ConfigError(f"{name} must be a string")
    if not value or value != value.strip():
        raise ConfigError(f"{name} must be a non-empty string without surrounding whitespace")
    return value


def _number(value: Any, name: str, *, allow_zero: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number")
    if not math.isfinite(value):
        raise ConfigError(f"{name} must be a finite number")
    if value < 0 or (value == 0 and not allow_zero):
        raise ConfigError(f"{name} must be {'non-negative' if allow_zero else 'positive'}")
    return float(value)


def _boolean(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{name} must be a boolean")
    return value


def load_settings(
    args: argparse.Namespace, environ: Mapping[str, str] | None = None
) -> Settings:
    environ = os.environ if environ is None else environ
    raw_config = getattr(args, "config", None)
    if raw_config is None:
        raw_config = environ.get("SPARK_FLEET_CONFIG")
    if raw_config is None:
        config_path = default_config_path(environ)
        explicit_config = False
    else:
        if not isinstance(raw_config, str) or not raw_config.strip():
            raise ConfigError("config path must not be empty")
        config_path = Path(raw_config).expanduser()
        explicit_config = True
    data = _load_toml(config_path, required=explicit_config)

    def pick(flag: str, env_name: str | None, key: str) -> Any:
        value = getattr(args, flag, None)
        if value is not None:
            return value
        if env_name is not None:
            env_value = environ.get(env_name)
            if env_value is not None:
                return env_value
        return data.get(key)

    url = pick("url", "SPARK_FLEET_CONTROLLER_URL", "url")
    url = DEFAULT_URL if url is None else url
    token = pick("token", "SPARK_FLEET_AGENT_TOKEN", "token")
    password = pick("password", "SPARK_FLEET_UI_PASSWORD", "password")
    timeout = pick("timeout", None, "timeout")
    wait_timeout = pick("wait_timeout", None, "wait_timeout")
    json_flag = pick("json", None, "json")
    yes_flag = pick("yes", None, "yes")

    return Settings(
        url=normalize_url(url),
        token=None if token is None else _string(token, "token"),
        password=None if password is None else _string(password, "UI password"),
        timeout=DEFAULT_TIMEOUT_SECONDS if timeout is None else _number(timeout, "timeout"),
        wait_timeout=(
            DEFAULT_WAIT_TIMEOUT_SECONDS
            if wait_timeout is None
            else _number(wait_timeout, "wait_timeout", allow_zero=True)
        ),
        json=False if json_flag is None else _boolean(json_flag, "json"),
        yes=False if yes_flag is None else _boolean(yes_flag, "yes"),
        config_path=config_path,
        session_file=session_path(environ),
    )


def _read_cache(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


@contextmanager
def _cache_lock(path: Path) -> Iterator[None]:
    """Serialise cache transactions across processes and threads.

    The lock lives in a sibling ``.lock`` file so that the session cache itself
    can keep being replaced atomically, and so that deleting the last entry
    never races with a concurrent writer holding the lock.
    """
    lock_path = path.with_name(f"{path.name}.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        os.chmod(lock_path, 0o600)
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def _write_cache(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".session-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def read_session(url: str, path: Path) -> CachedSession | None:
    entry = _read_cache(path).get(url)
    if not isinstance(entry, dict):
        return None
    cookie = entry.get("cookie")
    csrf = entry.get("csrf")
    expires_at = entry.get("expires_at")
    if not isinstance(cookie, str) or not isinstance(csrf, str):
        return None
    if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
        return None
    if expires_at <= time.time():
        return None
    return CachedSession(cookie=cookie, csrf=csrf, expires_at=float(expires_at))


def write_session(url: str, session: CachedSession, path: Path) -> None:
    with _cache_lock(path):
        data = _read_cache(path)
        data[url] = {
            "cookie": session.cookie,
            "csrf": session.csrf,
            "expires_at": session.expires_at,
        }
        _write_cache(path, data)


def delete_session(url: str, path: Path) -> None:
    with _cache_lock(path):
        data = _read_cache(path)
        if url not in data:
            return
        data.pop(url)
        if data:
            _write_cache(path, data)
        else:
            path.unlink(missing_ok=True)
