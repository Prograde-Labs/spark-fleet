"""Synchronous HTTP client used by the CLI."""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterator, Mapping
from typing import Any
from urllib.parse import quote

import httpx

from spark_fleet.cli.config import (
    CachedSession,
    Settings,
    delete_session,
    read_session,
    write_session,
)
from spark_fleet.cli.output import EXIT_AUTH, EXIT_ERROR, EXIT_JOB, EXIT_NETWORK, CliError
from spark_fleet.shared.security import (
    CSRF_HEADER_NAME,
    DEFAULT_SESSION_TTL_SECONDS,
    SESSION_COOKIE_NAME,
)

POLL_INTERVAL_SECONDS = 2.0
_MUTATING_METHODS = ("POST", "PUT", "PATCH", "DELETE")


def encode_segment(value: object) -> str:
    return quote(str(value), safe="")


def encode_path(value: object) -> str:
    return "/".join(encode_segment(part) for part in str(value).split("/"))


def _detail(response: httpx.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        return response.text.strip() or response.reason_phrase
    if isinstance(payload, dict) and "detail" in payload:
        return str(payload["detail"])
    return response.text.strip() or response.reason_phrase


def _session_ttl(response: httpx.Response) -> float:
    for header in response.headers.get_list("set-cookie"):
        match = re.search(r"[Mm]ax-[Aa]ge=(\d+)", header)
        if match:
            return float(match.group(1))
    return float(DEFAULT_SESSION_TTL_SECONDS)


class ControllerClient:
    """One controller connection with bearer or session authentication."""

    def __init__(
        self,
        settings: Settings,
        *,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.settings = settings
        self._sleep = sleep
        self._clock = clock
        self._client = httpx.Client(
            base_url=settings.url,
            timeout=settings.timeout,
            transport=transport,
        )
        self._session = read_session(settings.url, settings.session_file)
        if settings.token:
            self._mode = "bearer"
        elif self._session is not None:
            self._mode = "session"
        else:
            self._mode = "open"

    @property
    def auth_mode(self) -> str:
        return self._mode

    def close(self) -> None:
        self._client.close()

    def _headers(self, method: str) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.settings.token:
            headers["Authorization"] = f"Bearer {self.settings.token}"
        elif self._session is not None:
            headers["Cookie"] = f"{SESSION_COOKIE_NAME}={self._session.cookie}"
            if method in _MUTATING_METHODS:
                headers[CSRF_HEADER_NAME] = self._session.csrf
        return headers

    def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Any = None,
    ) -> Any:
        return self._send(method, path, params=params, json=json, retry=True)

    def _send(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None,
        json: Any,
        retry: bool,
    ) -> Any:
        try:
            response = self._client.request(
                method, path, params=params, json=json, headers=self._headers(method)
            )
        except httpx.HTTPError as exc:
            raise CliError(f"{method} {path} failed: {exc}", EXIT_NETWORK) from exc

        if response.status_code == 401 and retry and not self.settings.token:
            self._session = None
            self._mode = "open"
            delete_session(self.settings.url, self.settings.session_file)
            if self.settings.password:
                self.login(self.settings.password)
                return self._send(method, path, params=params, json=json, retry=False)
            raise CliError(_detail(response) or "authentication failed", EXIT_AUTH, status=401)
        if response.status_code in (401, 403):
            raise CliError(
                _detail(response) or "authentication failed",
                EXIT_AUTH,
                status=response.status_code,
            )
        if response.status_code >= 400:
            raise CliError(
                _detail(response) or response.reason_phrase,
                EXIT_ERROR,
                status=response.status_code,
            )
        if response.status_code == 204 or not response.content:
            return None
        try:
            return response.json()
        except ValueError as exc:
            raise CliError(
                f"{method} {path} returned invalid JSON",
                EXIT_ERROR,
                status=response.status_code,
            ) from exc

    def stream(
        self, path: str, *, params: Mapping[str, Any] | None = None
    ) -> Iterator[str]:
        return self._stream(path, params=params, retry=True)

    def _stream(
        self, path: str, *, params: Mapping[str, Any] | None, retry: bool
    ) -> Iterator[str]:
        try:
            request = self._client.build_request(
                "GET", path, params=params, headers=self._headers("GET")
            )
            response = self._client.send(request, stream=True)
        except httpx.HTTPError as exc:
            raise CliError(f"GET {path} failed: {exc}", EXIT_NETWORK) from exc
        try:
            if response.status_code == 401 and retry and not self.settings.token:
                response.close()
                self._session = None
                self._mode = "open"
                delete_session(self.settings.url, self.settings.session_file)
                if self.settings.password:
                    self.login(self.settings.password)
                    yield from self._stream(path, params=params, retry=False)
                    return
                raise CliError("authentication failed", EXIT_AUTH, status=401)
            if response.status_code >= 400:
                response.read()
                raise CliError(
                    _detail(response),
                    EXIT_AUTH if response.status_code in (401, 403) else EXIT_ERROR,
                    status=response.status_code,
                )
            yield from response.iter_lines()
        finally:
            response.close()

    def login(self, password: str) -> None:
        try:
            response = self._client.post("/api/login", json={"password": password})
        except httpx.HTTPError as exc:
            raise CliError(f"POST /api/login failed: {exc}", EXIT_NETWORK) from exc
        if response.status_code >= 400:
            raise CliError(
                _detail(response) or "login failed",
                EXIT_ERROR,
                status=response.status_code,
            )
        payload = response.json()
        csrf = payload.get("csrf") if isinstance(payload, dict) else None
        cookie = response.cookies.get(SESSION_COOKIE_NAME)
        if not isinstance(csrf, str) or not cookie:
            raise CliError("login response did not include a session", EXIT_ERROR)
        # The session cache is read by other processes, so its expiry must be
        # wall-clock time; ``self._clock`` is monotonic and only used for polling.
        self._session = CachedSession(
            cookie=cookie,
            csrf=csrf,
            expires_at=time.time() + _session_ttl(response),
        )
        self._mode = "session"
        write_session(self.settings.url, self._session, self.settings.session_file)

    def logout(self) -> None:
        self.request("POST", "/api/logout")
        self._session = None
        self._mode = "open"
        delete_session(self.settings.url, self.settings.session_file)

    def wait_job(
        self,
        job_id: str,
        *,
        on_event: Callable[[dict[str, Any]], None],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        timeout = self.settings.wait_timeout if timeout is None else timeout
        started = self._clock()
        after_id = 0
        while True:
            payload = self.request("GET", f"/api/jobs/{encode_segment(job_id)}")
            job = payload.get("job") if isinstance(payload, dict) else None
            events = payload.get("events") if isinstance(payload, dict) else None
            if not isinstance(job, dict):
                raise CliError("job response is malformed", EXIT_ERROR)
            for event in events or []:
                if not isinstance(event, dict):
                    continue
                event_id = event.get("id")
                if isinstance(event_id, int) and event_id > after_id:
                    after_id = event_id
                    on_event(event)
            status = job.get("status")
            if status in ("succeeded", "failed", "cancelled"):
                return job
            if timeout and self._clock() - started >= timeout:
                raise CliError(
                    f"job {job_id} timed out in state {status!r}", EXIT_JOB
                )
            self._sleep(POLL_INTERVAL_SECONDS)

    def wait_agent_job(
        self,
        node_id: str,
        job_id: str,
        *,
        on_state: Callable[[dict[str, Any]], None],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        timeout = self.settings.wait_timeout if timeout is None else timeout
        started = self._clock()
        while True:
            payload = self.request(
                "GET",
                f"/api/nodes/{encode_segment(node_id)}/jobs/{encode_segment(job_id)}",
            )
            job = payload.get("job") if isinstance(payload, dict) else None
            if not isinstance(job, dict):
                raise CliError("agent job response is malformed", EXIT_ERROR)
            on_state(job)
            if job.get("state") in ("succeeded", "failed", "cancelled"):
                return job
            if timeout and self._clock() - started >= timeout:
                raise CliError(
                    f"agent job {job_id} timed out in state {job.get('state')!r}", EXIT_JOB
                )
            self._sleep(POLL_INTERVAL_SECONDS)

    def wait_model_job(
        self,
        node_id: str,
        job_id: str,
        *,
        on_state: Callable[[dict[str, Any]], None],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        timeout = self.settings.wait_timeout if timeout is None else timeout
        started = self._clock()
        while True:
            payload = self.request(
                "GET",
                f"/api/models/jobs/{encode_segment(node_id)}/{encode_segment(job_id)}",
            )
            job = payload.get("job") if isinstance(payload, dict) else None
            if not isinstance(job, dict):
                raise CliError("model job response is malformed", EXIT_ERROR)
            on_state(job)
            if job.get("state") in ("succeeded", "failed", "cancelled"):
                return job
            if timeout and self._clock() - started >= timeout:
                raise CliError(
                    f"model job {job_id} timed out in state {job.get('state')!r}", EXIT_JOB
                )
            self._sleep(POLL_INTERVAL_SECONDS)
