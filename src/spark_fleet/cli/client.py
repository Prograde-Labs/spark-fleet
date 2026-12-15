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
from spark_fleet.cli.output import (
    EXIT_AUTH,
    EXIT_ERROR,
    EXIT_JOB,
    EXIT_NETWORK,
    EXIT_USAGE,
    CliError,
)
from spark_fleet.shared.security import (
    CSRF_HEADER_NAME,
    DEFAULT_SESSION_TTL_SECONDS,
    SESSION_COOKIE_NAME,
)

POLL_INTERVAL_SECONDS = 2.0
_MUTATING_METHODS = ("POST", "PUT", "PATCH", "DELETE")
_AUTH_STATUSES = (401, 403)
_TERMINAL_STATES = ("succeeded", "failed", "cancelled")


def encode_segment(value: object) -> str:
    return quote(str(value), safe="")


def encode_path(value: object) -> str:
    parts = str(value).split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise CliError("invalid path segment", EXIT_USAGE)
    return "/".join(encode_segment(part) for part in parts)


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

    def _clear_session(self) -> None:
        """Forget the cached session in memory, on disk and in the cookie jar.

        Any 401 or 403 proves the cached session is no longer usable, so no
        trace of it may survive the failed request — including cookies that
        httpx itself stored from a login response. Re-authenticating writes a
        fresh entry.
        """
        self._session = None
        # A bearer token lives in settings, not in the session cache, so requests
        # will keep sending ``Authorization`` and the mode must stay truthful.
        self._mode = "bearer" if self.settings.token else "open"
        self._client.cookies.clear()
        try:
            delete_session(self.settings.url, self.settings.session_file)
        except OSError:
            pass

    def _response_detail(
        self, method: str, path: str, response: httpx.Response, fallback: str
    ) -> str:
        """Read an error body, mapping a disconnect while reading to a network error."""
        try:
            response.read()
            return _detail(response) or fallback
        except httpx.HTTPError as exc:
            raise CliError(f"{method} {path} failed: {exc}", EXIT_NETWORK) from exc

    def _headers(self, path: str, method: str) -> dict[str, str]:
        headers: dict[str, str] = {}
        if path not in ("/events", "/api") and not path.startswith("/api/"):
            return headers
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
        timeout: float | None = None,
    ) -> Any:
        return self._send(method, path, params=params, json=json, retry=True, timeout=timeout)

    def _send(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None,
        json: Any,
        retry: bool,
        timeout: float | None,
    ) -> Any:
        deadline = None if timeout is None else self._clock() + timeout

        def remaining() -> float | None:
            if deadline is None:
                return None
            budget = deadline - self._clock()
            if budget <= 0:
                raise CliError(f"{method} {path} timed out", EXIT_NETWORK)
            return budget

        try:
            response = self._client.request(
                method,
                path,
                params=params,
                json=json,
                headers=self._headers(path, method),
                timeout=self._client.timeout if timeout is None else timeout,
            )
        except httpx.HTTPError as exc:
            raise CliError(f"{method} {path} failed: {exc}", EXIT_NETWORK) from exc
        finally:
            self._client.cookies.clear()

        if response.status_code in _AUTH_STATUSES:
            status = response.status_code
            self._clear_session()
            detail = self._response_detail(method, path, response, "authentication failed")
            if status == 401 and retry and not self.settings.token and self.settings.password:
                self.login(self.settings.password, timeout=remaining())
                return self._send(
                    method, path, params=params, json=json, retry=False, timeout=remaining()
                )
            raise CliError(detail, EXIT_AUTH, status=status)
        if response.status_code >= 400:
            raise CliError(
                self._response_detail(
                    method, path, response, response.reason_phrase or "request failed"
                ),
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
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Iterator[str]:
        """Yield response lines, treating an explicit read timeout as end of stream."""
        return self._stream(path, params=params, timeout=timeout, retry=True)

    def _stream(
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None,
        timeout: float | None,
        retry: bool,
    ) -> Iterator[str]:
        try:
            request = self._client.build_request(
                "GET",
                path,
                params=params,
                headers=self._headers(path, "GET"),
                timeout=self._client.timeout if timeout is None else timeout,
            )
            response = self._client.send(request, stream=True)
        except httpx.HTTPError as exc:
            raise CliError(f"GET {path} failed: {exc}", EXIT_NETWORK) from exc
        finally:
            self._client.cookies.clear()
        try:
            if response.status_code in _AUTH_STATUSES:
                status = response.status_code
                # Clear first: the session is already proven unusable, so a
                # disconnect while reading the error body must not preserve it.
                self._clear_session()
                detail = self._response_detail("GET", path, response, "authentication failed")
                if status == 401 and retry and not self.settings.token and self.settings.password:
                    response.close()
                    self.login(self.settings.password)
                    yield from self._stream(path, params=params, timeout=timeout, retry=False)
                    return
                raise CliError(detail, EXIT_AUTH, status=status)
            if response.status_code >= 400:
                raise CliError(
                    self._response_detail(
                        "GET", path, response, response.reason_phrase or "request failed"
                    ),
                    EXIT_ERROR,
                    status=response.status_code,
                )
            try:
                yield from response.iter_lines()
            except httpx.TimeoutException as exc:
                if timeout is not None:
                    return
                raise CliError(f"GET {path} failed: {exc}", EXIT_NETWORK) from exc
            except httpx.HTTPError as exc:
                raise CliError(f"GET {path} failed: {exc}", EXIT_NETWORK) from exc
        finally:
            response.close()

    def login(self, password: str, *, timeout: float | None = None) -> dict[str, Any]:
        """Log in, cache the session, and return the controller's payload."""
        try:
            response = self._client.post(
                "/api/login",
                json={"password": password},
                headers=self._headers("/api/login", "POST"),
                timeout=self._client.timeout if timeout is None else timeout,
            )
        except httpx.HTTPError as exc:
            raise CliError(f"POST /api/login failed: {exc}", EXIT_NETWORK) from exc
        finally:
            self._client.cookies.clear()
        if response.status_code in _AUTH_STATUSES:
            # A rejected login also proves the cached session is unusable.
            self._clear_session()
            raise CliError(
                self._response_detail("POST", "/api/login", response, "login failed"),
                EXIT_AUTH,
                status=response.status_code,
            )
        if response.status_code >= 400:
            raise CliError(
                self._response_detail("POST", "/api/login", response, "login failed"),
                EXIT_ERROR,
                status=response.status_code,
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise CliError(
                "login response was not valid JSON",
                EXIT_ERROR,
                status=response.status_code,
            ) from exc
        if not isinstance(payload, dict):
            raise CliError(
                "login response is malformed",
                EXIT_ERROR,
                status=response.status_code,
            )
        csrf = payload.get("csrf")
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
        self._mode = "bearer" if self.settings.token else "session"
        try:
            write_session(self.settings.url, self._session, self.settings.session_file)
        except OSError as exc:
            raise CliError(f"could not write session cache: {exc}", EXIT_USAGE) from exc
        return payload

    def logout(self) -> Any:
        """Log out, clear the cached session, and return the controller's payload.

        The payload is returned unchanged — including ``None`` for a bodyless
        (204) response — so ``--json`` stays a true pass-through. Callers that
        only want to report success use their render lambda, which ignores it.
        """
        payload = self.request("POST", "/api/logout")
        self._clear_session()
        return payload

    def wait_job(
        self,
        job_id: str,
        *,
        on_event: Callable[[dict[str, Any]], None],
        timeout: float | None = None,
        include_response: bool = False,
    ) -> dict[str, Any]:
        timeout = self.settings.wait_timeout if timeout is None else timeout
        deadline = None if not timeout else self._clock() + timeout
        after_id = 0
        status: str | None = None
        while True:
            if status is not None:
                # Checked at the top of the loop so no request starts after the budget.
                self._wait_for_next_poll(deadline, f"job {job_id} timed out in state {status!r}")
            payload = self._poll(
                f"/api/jobs/{encode_segment(job_id)}",
                deadline,
                f"job {job_id} timed out in state {status!r}",
            )
            job = payload.get("job") if isinstance(payload, dict) else None
            if not isinstance(job, dict):
                raise CliError(f"job {job_id} response is malformed", EXIT_ERROR)
            status = job.get("status")
            if not isinstance(status, str):
                raise CliError(f"job {job_id} response is malformed", EXIT_ERROR)
            events = payload.get("events")
            if not isinstance(events, list):
                raise CliError(f"job {job_id} response is malformed", EXIT_ERROR)
            for event in events:
                if not isinstance(event, dict):
                    continue
                event_id = event.get("id")
                if isinstance(event_id, int) and event_id > after_id:
                    after_id = event_id
                    on_event(event)
            if status in _TERMINAL_STATES:
                return payload if include_response else job

    def wait_agent_job(
        self,
        node_id: str,
        job_id: str,
        *,
        on_state: Callable[[dict[str, Any]], None],
        timeout: float | None = None,
        include_response: bool = False,
    ) -> dict[str, Any]:
        timeout = self.settings.wait_timeout if timeout is None else timeout
        deadline = None if not timeout else self._clock() + timeout
        state: str | None = None
        while True:
            if state is not None:
                self._wait_for_next_poll(
                    deadline, f"agent job {job_id} timed out in state {state!r}"
                )
            payload = self._poll(
                f"/api/nodes/{encode_segment(node_id)}/jobs/{encode_segment(job_id)}",
                deadline,
                f"agent job {job_id} timed out in state {state!r}",
            )
            job = payload.get("job") if isinstance(payload, dict) else None
            if not isinstance(job, dict):
                raise CliError(f"agent job {job_id} response is malformed", EXIT_ERROR)
            state = job.get("state")
            if not isinstance(state, str):
                raise CliError(f"agent job {job_id} response is malformed", EXIT_ERROR)
            on_state(job)
            if state in _TERMINAL_STATES:
                return payload if include_response else job

    def wait_model_job(
        self,
        node_id: str,
        job_id: str,
        *,
        on_state: Callable[[dict[str, Any]], None],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        timeout = self.settings.wait_timeout if timeout is None else timeout
        deadline = None if not timeout else self._clock() + timeout
        state: str | None = None
        while True:
            if state is not None:
                self._wait_for_next_poll(
                    deadline, f"model job {job_id} timed out in state {state!r}"
                )
            payload = self._poll(
                f"/api/models/jobs/{encode_segment(node_id)}/{encode_segment(job_id)}",
                deadline,
                f"model job {job_id} timed out in state {state!r}",
            )
            job = payload.get("job") if isinstance(payload, dict) else None
            if not isinstance(job, dict):
                raise CliError(f"model job {job_id} response is malformed", EXIT_ERROR)
            state = job.get("state")
            if not isinstance(state, str):
                raise CliError(f"model job {job_id} response is malformed", EXIT_ERROR)
            on_state(job)
            if state in _TERMINAL_STATES:
                return job

    def _poll(self, path: str, deadline: float | None, message: str) -> Any:
        remaining = None if deadline is None else deadline - self._clock()
        if remaining is not None and remaining <= 0:
            raise CliError(message, EXIT_JOB)
        try:
            payload = self.request("GET", path, timeout=remaining)
        except CliError as exc:
            if exc.exit_code == EXIT_NETWORK and deadline is not None and self._clock() >= deadline:
                raise CliError(message, EXIT_JOB) from exc
            raise
        if deadline is not None and self._clock() >= deadline:
            raise CliError(message, EXIT_JOB)
        return payload

    def _wait_for_next_poll(self, deadline: float | None, timeout_message: str) -> None:
        """Wait for the next poll, raising once ``deadline`` is exhausted.

        The deadline is checked both before and after the capped sleep so that no
        request is ever issued at or past the budget.
        """
        if deadline is None:
            self._sleep(POLL_INTERVAL_SECONDS)
            return
        remaining = deadline - self._clock()
        if remaining <= 0:
            raise CliError(timeout_message, EXIT_JOB)
        self._sleep(min(POLL_INTERVAL_SECONDS, remaining))
        if deadline - self._clock() <= 0:
            raise CliError(timeout_message, EXIT_JOB)
