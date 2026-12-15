"""Tests for event streaming and import commands."""

from __future__ import annotations

import json

import httpx
import pytest
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_NETWORK, EXIT_USAGE, CliError

SSE = (
    "event: job.phase\n"
    'data: {"phase":"load","message":"started"}\n'
    "\n"
    "event: node.health\n"
    'data: {"node_id":"spark-01"}\n'
    "\n"
)


def test_events_filters_and_limits_json(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200, text=SSE, headers={"content-type": "text/event-stream"}
        )

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "events", "--type", "job", "--limit", "1"])

    assert args.func(cli, args) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 1
    item = json.loads(lines[0])
    assert item["type"] == "job.phase"
    assert item["data"]["message"] == "started"
    assert isinstance(item["ts"], float)


def test_events_text_output(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200, text=SSE, headers={"content-type": "text/event-stream"}
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["events", "--limit", "1"])

    assert args.func(cli, args) == 0
    assert "job.phase" in capsys.readouterr().out


@pytest.mark.parametrize("duration", [None, "0.05"])
def test_events_idle_read_timeout(tmp_path, capsys, duration):
    seen = {}

    class IdleAfterEvent(httpx.SyncByteStream):
        def __iter__(self):
            yield b'event: job.phase\ndata: {"phase":"load"}\n\n'
            raise httpx.ReadTimeout("stream is idle")

    def handler(request):
        seen["read_timeout"] = request.extensions["timeout"]["read"]
        return httpx.Response(
            200, stream=IdleAfterEvent(), headers={"content-type": "text/event-stream"}
        )

    cli = make_cli(handler, tmp_path, json_mode=True)
    argv = ["--json", "events", "--type", "job"]
    if duration is not None:
        argv.extend(["--duration", duration])
    args = build_parser().parse_args(argv)

    if duration is None:
        with pytest.raises(CliError) as excinfo:
            args.func(cli, args)
        assert excinfo.value.exit_code == EXIT_NETWORK
        assert seen["read_timeout"] == 5.0
    else:
        assert args.func(cli, args) == 0
        assert seen["read_timeout"] == 0.05
    item = json.loads(capsys.readouterr().out)
    assert item["type"] == "job.phase"
    assert item["data"] == {"phase": "load"}


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ('data: {"node":"spark-01"}\n\n', [("message", {"node": "spark-01"})]),
        ("event: job.phase\n\n", []),
        (
            'event: job.phase\ndata: {"phase":\n: keepalive\ndata: "load"}\n\n',
            [("job.phase", {"phase": "load"})],
        ),
    ],
)
def test_events_dispatch_sse_frames(tmp_path, capsys, body, expected):
    def handler(request):
        return httpx.Response(200, text=body, headers={"content-type": "text/event-stream"})

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "events"])

    assert args.func(cli, args) == 0
    items = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [(item["type"], item["data"]) for item in items] == expected


@pytest.mark.parametrize("limit", ["0", "-1"])
def test_events_nonpositive_limit_is_usage_error(tmp_path, limit):
    def handler(request):
        pytest.fail("a nonpositive --limit must be rejected before contacting the controller")

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["events", "--limit", limit])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_import_plan_maps_sources(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "proposals": [{"name": "glm", "recipe": {}, "yaml": "", "diff": ""}],
                "skipped": [],
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["import", "plan", "--source", "spark-01=http://old:8091"]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {"sources": [{"nodeId": "spark-01", "url": "http://old:8091"}]}


def test_import_apply_requires_yes_and_sends_confirm(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"created": ["glm"]})

    cli = make_cli(handler, tmp_path, yes=True)
    args = build_parser().parse_args(
        ["import", "apply", "--source", "spark-01=http://old:8091"]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {
        "sources": [{"nodeId": "spark-01", "url": "http://old:8091"}],
        "confirm": True,
    }


def test_import_apply_requires_yes_without_tty(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"created": []})

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(
        ["--json", "import", "apply", "--source", "spark-01=http://old:8091"]
    )

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_import_bad_source_is_usage_error(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"proposals": [], "skipped": []})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["import", "plan", "--source", "bad"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_import_apply_validates_source_before_confirmation(tmp_path):
    def handler(request):
        pytest.fail("a malformed --source must be rejected before contacting the controller")

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "import", "apply", "--source", "bad"])

    with pytest.raises(CliError, match="invalid --source") as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


@pytest.mark.parametrize("duration", ["0", "-1", "nan", "inf"])
def test_events_reject_invalid_duration(tmp_path, duration):
    cli = make_cli(lambda request: pytest.fail("unexpected request"), tmp_path)
    args = build_parser().parse_args(["events", "--duration", duration])
    with pytest.raises(CliError) as exc:
        args.func(cli, args)
    assert exc.value.exit_code == EXIT_USAGE


def test_events_deadline_survives_keepalive(tmp_path):
    import time

    class SlowStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b": keepalive\n"
            time.sleep(0.5)
            yield b"\n"

    cli = make_cli(lambda request: httpx.Response(200, stream=SlowStream()), tmp_path)
    args = build_parser().parse_args(["events", "--duration", "0.1"])
    start = time.monotonic()
    assert args.func(cli, args) == 0
    assert time.monotonic() - start < 0.4


def test_deadline_stream_uses_bounded_queue(monkeypatch):
    import queue
    import time

    from spark_fleet.cli.commands import events

    queues = []
    original_queue = queue.Queue

    def make_queue(*args, **kwargs):
        result = original_queue(*args, **kwargs)
        queues.append(result)
        return result

    monkeypatch.setattr(events.queue, "Queue", make_queue)
    lines = events._deadline_lines(iter(["line"]), time.monotonic() + 1)
    assert list(lines) == ["line"]
    assert queues[0].maxsize > 0
