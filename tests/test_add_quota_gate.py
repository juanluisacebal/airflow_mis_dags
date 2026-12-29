"""The gate goes on every job that starts a workflow, and only on those."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")
spec = importlib.util.spec_from_file_location(
    "add_quota_gate", Path(__file__).resolve().parents[1] / "scripts" / "add_quota_gate.py"
)
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)

FLOW = """name: x
on:
  push: { branches: [main] }
  pull_request:

concurrency:
  group: deploy
  cancel-in-progress: false

jobs:
  # tests
  test:
    runs-on: ubuntu-latest
    steps:
      - run: "true"
  image:
    runs-on: ubuntu-latest
    if: github.ref == 'refs/heads/main'
    steps:
      - run: "true"
  deploy:
    needs: [test, image]
    runs-on: [self-hosted]
    steps:
      - run: "true"
"""


def test_gate_and_conditions():
    out = yaml.safe_load(tool.add_gate(FLOW))
    jobs = out["jobs"]
    assert list(jobs) == ["cupo", "test", "image", "deploy"]
    assert jobs["cupo"]["if"] == f"${{{{ !({tool.PASS}) }}}}"
    assert jobs["test"]["if"] == f"${{{{ {tool.PASS} }}}}"
    assert jobs["image"]["if"] == f"${{{{ (github.ref == 'refs/heads/main') && ({tool.PASS}) }}}}"
    assert "if" not in jobs["deploy"]
    assert out["concurrency"]["group"].startswith("deploy-${{")
    assert "pull_request" in out["concurrency"]["cancel-in-progress"]


def test_running_it_twice_changes_nothing():
    once = tool.add_gate(FLOW)
    assert tool.add_gate(once) == once


def test_missing_concurrency_is_added():
    block = "concurrency:\n  group: deploy\n  cancel-in-progress: false\n\n"
    out = yaml.safe_load(tool.add_gate(FLOW.replace(block, "")))
    assert "github.event.pull_request.number" in out["concurrency"]["group"]


def test_a_workflow_without_pull_requests_keeps_its_concurrency():
    out = yaml.safe_load(tool.add_gate(FLOW.replace("  pull_request:\n", "")))
    assert out["concurrency"] == {"group": "deploy", "cancel-in-progress": False}
