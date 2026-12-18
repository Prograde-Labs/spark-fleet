"""Tests for recipe commands."""

from __future__ import annotations

import json
from io import BytesIO, TextIOWrapper

import httpx
import pytest
from cli_support import make_cli

from spark_fleet.cli.main import build_parser
from spark_fleet.cli.output import EXIT_USAGE, CliError

RECIPE_YAML = """\
apiVersion: spark-fleet/v1
kind: Recipe
metadata:
  name: glm
spec:
  mode: deployment
  runtime: vllm
  model:
    repo: org/model
    servedName: GLM
  roles:
    - name: head
      node: spark-01
      class: heavy
      inferencePort: 8888
      service:
        image: vllm:tag
"""


def test_recipes_list_renders_table(tmp_path, capsys):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "recipes": [
                    {
                        "name": "glm",
                        "mode": "deployment",
                        "runtime": "vllm",
                        "roles": 1,
                        "servedName": "GLM",
                    }
                ]
            },
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["recipes", "list"])

    assert args.func(cli, args) == 0
    out = capsys.readouterr().out
    assert "glm" in out
    assert "GLM" in out


def test_recipes_show_prints_yaml(tmp_path, capsys):
    def handler(request):
        return httpx.Response(200, json={"name": "glm", "yaml": RECIPE_YAML})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["recipes", "show", "glm"])

    assert args.func(cli, args) == 0
    assert capsys.readouterr().out == RECIPE_YAML


def test_recipes_validate_sends_yaml(tmp_path):
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "recipe": {"metadata": {"name": "glm"}},
                "yaml": RECIPE_YAML,
                "rendered": [
                    {
                        "role": "head",
                        "node": "spark-01",
                        "containerName": "spark-fleet-glm-head",
                    }
                ],
            },
        )

    path = tmp_path / "glm.yaml"
    path.write_text(RECIPE_YAML, encoding="utf-8")
    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["recipes", "validate", str(path)])

    assert args.func(cli, args) == 0
    assert seen["body"] == {"yaml": RECIPE_YAML}


def test_recipes_put_reads_stdin(tmp_path, monkeypatch, capsys):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"name": "glm", "yaml": RECIPE_YAML})

    monkeypatch.setattr("sys.stdin", __import__("io").StringIO(RECIPE_YAML))
    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(["recipes", "put", "glm", "-"])

    assert args.func(cli, args) == 0
    assert seen["method"] == "PUT"
    assert seen["path"] == "/api/recipes/glm"
    assert seen["body"] == {"yaml": RECIPE_YAML}
    assert "glm" in capsys.readouterr().out


def test_recipes_delete_requires_yes(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"deleted": "glm"})

    cli = make_cli(handler, tmp_path, json_mode=True)
    args = build_parser().parse_args(["--json", "recipes", "delete", "glm"])

    with pytest.raises(CliError) as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


@pytest.mark.parametrize("command", [("validate",), ("put", "glm")])
def test_recipes_reject_invalid_utf8_file(tmp_path, command):
    path = tmp_path / "invalid.yaml"
    path.write_bytes(b"\xff\xfe")
    cli = make_cli(lambda _: pytest.fail("unexpected controller request"), tmp_path)
    args = build_parser().parse_args(["recipes", *command, str(path)])

    with pytest.raises(CliError, match="could not read .*invalid.yaml:") as excinfo:
        args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


@pytest.mark.parametrize("command", [("validate",), ("put", "glm")])
def test_recipes_reject_invalid_utf8_stdin(tmp_path, monkeypatch, command):
    cli = make_cli(lambda _: pytest.fail("unexpected controller request"), tmp_path)
    args = build_parser().parse_args(["recipes", *command, "-"])

    with TextIOWrapper(BytesIO(b"\xff\xfe"), encoding="utf-8") as stdin:
        monkeypatch.setattr("sys.stdin", stdin)
        with pytest.raises(CliError, match="could not read -:") as excinfo:
            args.func(cli, args)
    assert excinfo.value.exit_code == EXIT_USAGE


def test_swap_model_previews_and_resolves_served_name(tmp_path):
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path, request.content))
        if request.method == "GET":
            return httpx.Response(200, json={"name": "glm", "yaml": RECIPE_YAML})
        return httpx.Response(
            200,
            json={"name": "glm", "yaml": RECIPE_YAML, "diff": "- old\n+ new"},
        )

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        ["recipes", "swap-model", "glm", "--repo", "org/other"]
    )

    assert args.func(cli, args) == 0
    assert calls[0][0] == "GET"
    body = json.loads(calls[1][2])
    assert body == {"repo": "org/other", "servedName": "GLM", "apply": False}


def test_swap_model_apply_sends_true(tmp_path):
    seen = {}

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"name": "glm", "yaml": RECIPE_YAML})
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"name": "glm", "yaml": RECIPE_YAML, "diff": ""})

    cli = make_cli(handler, tmp_path)
    args = build_parser().parse_args(
        [
            "recipes", "swap-model", "glm", "--repo", "org/other",
            "--served-name", "OTHER", "--revision", "main", "--apply",
        ]
    )

    assert args.func(cli, args) == 0
    assert seen["body"] == {
        "repo": "org/other",
        "servedName": "OTHER",
        "revision": "main",
        "apply": True,
    }
