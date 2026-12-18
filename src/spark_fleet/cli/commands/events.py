"""SSE event streaming."""

from __future__ import annotations

import json
import math
import queue
import threading
import time

from spark_fleet.cli.output import EXIT_OK, EXIT_USAGE, CliError


def register(subparsers) -> None:
    parser = subparsers.add_parser("events", help="Stream controller events")
    parser.add_argument("--type", help="only events whose type starts with this prefix")
    parser.add_argument("--limit", type=int, help="stop after this many events")
    parser.add_argument("--duration", type=float, help="stop after this many seconds")
    parser.set_defaults(func=stream_events)


def _iter_events(lines, *, deadline=None):
    event_type = None
    data_lines = []
    for line in lines:
        if deadline is not None and time.monotonic() >= deadline:
            return
        if line == "":
            if data_lines:
                payload_text = "\n".join(data_lines)
                try:
                    payload = json.loads(payload_text)
                except ValueError:
                    payload = {"raw": payload_text}
                yield {"type": event_type or "message", "data": payload, "ts": time.time()}
            event_type = None
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if field == "event":
            event_type = value
        elif field == "data":
            data_lines.append(value)


def stream_events(cli, args) -> int:
    if args.limit is not None and args.limit <= 0:
        raise CliError("--limit must be positive", EXIT_USAGE)
    if args.duration is not None and (not math.isfinite(args.duration) or args.duration <= 0):
        raise CliError("--duration must be positive and finite", EXIT_USAGE)

    deadline = time.monotonic() + args.duration if args.duration is not None else None
    lines = cli.client.stream("/events", timeout=args.duration)
    if deadline is not None:
        lines = _deadline_lines(lines, deadline)
    count = 0
    for item in _iter_events(lines, deadline=deadline):
        if args.type and not str(item["type"]).startswith(args.type):
            continue
        if cli.json:
            print(json.dumps(item, sort_keys=True, default=str), flush=True)
        else:
            data = json.dumps(item["data"], sort_keys=True, default=str, separators=(",", ":"))
            print(f"{item['type']} {data}", flush=True)
        count += 1
        if args.limit is not None and count >= args.limit:
            break
    return EXIT_OK


def _deadline_lines(lines, deadline):
    items = queue.Queue(maxsize=1000)
    stop = threading.Event()
    end = object()

    def produce():
        try:
            for line in lines:
                if stop.is_set():
                    break
                items.put((line, None))
        except Exception as exc:
            items.put((end, exc))
        finally:
            items.put((end, None))

    threading.Thread(target=produce, daemon=True).start()
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            try:
                line, error = items.get(timeout=remaining)
            except queue.Empty:
                return
            if error is not None:
                raise error
            if line is end:
                return
            yield line
    finally:
        stop.set()
