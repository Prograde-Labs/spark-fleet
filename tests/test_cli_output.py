"""Tests for CLI output helpers and confirmation."""

from __future__ import annotations

import json

import pytest

from spark_fleet.cli.output import (
    EXIT_USAGE,
    CliError,
    confirm,
    print_fields,
    print_json,
    print_table,
)


def test_print_json_is_sorted_and_indented(capsys):
    print_json({"b": 1, "a": 2})
    assert capsys.readouterr().out == '{\n  "a": 2,\n  "b": 1\n}\n'


def test_print_table_aligns_columns(capsys):
    print_table(["ID", "STATE"], [["a", "running"], ["bb", "ok"]])
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "ID  STATE"
    assert lines[2] == "a   running"
    assert lines[3] == "bb  ok"


def test_print_fields_sorts_and_serializes_nested(capsys):
    print_fields({"z": 1, "a": {"b": 2}})
    assert capsys.readouterr().out == 'a: {"b": 2}\nz: 1\n'


def test_confirm_accepts_yes_flag_without_tty():
    assert confirm("Delete node", assume_yes=True, json_mode=False, is_tty=False)


def test_confirm_requires_yes_when_not_a_tty():
    with pytest.raises(CliError) as excinfo:
        confirm("Delete node", assume_yes=False, json_mode=True, is_tty=False)
    assert excinfo.value.exit_code == EXIT_USAGE
    assert "--yes" in str(excinfo.value)


def test_confirm_prompts_on_a_tty():
    assert confirm(
        "Delete node",
        assume_yes=False,
        json_mode=False,
        is_tty=True,
        input_fn=lambda prompt: "y",
    )
    assert not confirm(
        "Delete node",
        assume_yes=False,
        json_mode=False,
        is_tty=True,
        input_fn=lambda prompt: "",
    )


def test_print_error_writes_stderr_and_json(capsys):
    from spark_fleet.cli.output import print_error

    print_error("boom", status=1, json_mode=True)
    captured = capsys.readouterr()
    assert captured.err == "error: boom\n"
    assert json.loads(captured.out) == {"error": "boom", "status": 1}
