"""Plain-text and JSON output, exit codes, and CLI errors."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from typing import TextIO

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2
EXIT_NETWORK = 3
EXIT_AUTH = 4
EXIT_JOB = 5


class CliError(Exception):
    """An error that maps to a documented exit code."""

    def __init__(self, message: str, exit_code: int, *, status: int | None = None):
        super().__init__(message)
        self.exit_code = exit_code
        self.status = status


def print_json(data: object) -> None:
    print(json.dumps(data, indent=2, sort_keys=True, default=str))


def print_table(headers: Sequence[str], rows: Sequence[Sequence[object]]) -> None:
    text_rows = [[str(cell) for cell in row] for row in rows]
    widths = [len(str(header)) for header in headers]
    for row in text_rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(cell))

    def line(cells: Sequence[str]) -> None:
        print("  ".join(cell.ljust(widths[index]) for index, cell in enumerate(cells)).rstrip())

    line([str(header) for header in headers])
    print("  ".join("-" * width for width in widths).rstrip())
    for row in text_rows:
        line(row)


def print_fields(mapping: Mapping[str, object], *, prefix: str = "") -> None:
    for key in sorted(mapping):
        value = mapping[key]
        if isinstance(value, (dict, list)):
            value = json.dumps(value, sort_keys=True, default=str)
        print(f"{prefix}{key}: {value}")


def confirm(
    action: str,
    *,
    assume_yes: bool,
    json_mode: bool,
    is_tty: bool,
    input_fn=input,
) -> bool:
    if assume_yes:
        return True
    if json_mode or not is_tty:
        raise CliError(f"{action} requires --yes", EXIT_USAGE)
    answer = input_fn(f"{action}? [y/N] ")
    return answer.strip().lower() in ("y", "yes")


def print_error(
    message: str,
    *,
    status: int,
    json_mode: bool,
    stream: TextIO | None = None,
) -> None:
    stream = sys.stderr if stream is None else stream
    print(f"error: {message}", file=stream)
    if json_mode:
        print(json.dumps({"error": message, "status": status}, sort_keys=True))
