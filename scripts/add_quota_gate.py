#!/usr/bin/env python3
"""Add the daily quota gate (see airflow3/dags/actions_quota_gate.py) to the workflows of a private repo.

    python scripts/add_quota_gate.py path/to/.github/workflows/deploy.yml ...

In each file:
- a `cupo` job that fails at the start when the quota is used up. It only takes a runner in that case, and the
  cheapest one, so the gate is free the rest of the time;
- the same condition on every job that starts the workflow. The jobs after them are skipped with them;
- a concurrency group, so a new push cancels the previous run of its pull request. On a branch the run that is
  going finishes, because it may be deploying, and only the newest of those waiting runs after it.

Manual runs, re-runs and `[urgente]` in the commit message or in the PR title skip the gate. It can be run again.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

PASS = (
    "vars.CI_CUPO != 'agotado' || github.run_attempt > 1 || endsWith(github.event_name, '_dispatch') || "
    "contains(github.event.head_commit.message || github.event.pull_request.title, '[urgente]')"
)
GATE = f"""  # Daily GitHub Actions quota: with CI_CUPO=agotado it fails here and Airflow re-runs it later.
  # Urgent: "Re-run all jobs", a manual run, or [urgente] in the commit message or in the PR title.
  cupo:
    if: ${{{{ !({PASS}) }}}}
    runs-on: ubuntu-slim
    timeout-minutes: 1
    permissions: {{}}
    steps:
      - env:
          HASTA: ${{{{ vars.CI_CUPO_HASTA || 'cuando haya saldo' }}}}
        run: |
          echo "::error::Cupo diario de GitHub Actions agotado. Se relanza solo a partir de: $HASTA"
          exit 1

"""
SUFFIX = "${{ github.event.pull_request.number || github.ref }}"
CANCEL = "${{ github.event_name == 'pull_request' }}"


def _inner(condition: str) -> str:
    condition = condition.strip()
    if condition.startswith("${{") and condition.endswith("}}"):
        condition = condition[3:-2].strip()
    return condition


def add_gate(text: str) -> str:
    flow = yaml.safe_load(text)
    if "cupo" in flow["jobs"]:
        return text
    events = flow.get("on", flow.get(True))
    has_pr = "pull_request" in events
    lines = text.splitlines(keepends=True)

    for name, job in flow["jobs"].items():
        if job.get("needs"):
            continue
        start = next(i for i, line in enumerate(lines) if re.match(rf"  {re.escape(name)}:\s*(#.*)?$", line))
        end = next((i for i in range(start + 1, len(lines)) if re.match(r"  [\w-]+:|\S", lines[i])), len(lines))
        old = next((i for i in range(start + 1, end) if re.match(r"    if:", lines[i])), None)
        condition = PASS
        if old is not None:
            if re.match(r"    if:\s*[|>]", lines[old]):
                raise SystemExit(f"{name}: multi-line if, add the gate by hand")
            condition = f"({_inner(str(job['if']))}) && ({PASS})"
            del lines[old]
        lines.insert(start + 1, f"    if: ${{{{ {condition} }}}}\n")

    jobs = next(i for i, line in enumerate(lines) if re.match(r"jobs:", line))
    lines.insert(jobs + 1, GATE)

    group = flow.get("concurrency")
    if has_pr and not group:
        prefix = "ci-${{ github.workflow }}"
        lines.insert(jobs, f"concurrency:\n  group: {prefix}-{SUFFIX}\n  cancel-in-progress: {CANCEL}\n\n")
    elif has_pr and "${{" not in group["group"]:
        # One group for everything: a pull request could throw out of the queue a deploy of main.
        first = next(i for i, line in enumerate(lines) if re.match(r"concurrency:", line))
        last = first + 1
        while re.match(r"  \S", lines[last]):
            last += 1
        lines[first:last] = [
            f"concurrency:\n  group: {group['group']}-{SUFFIX}\n  cancel-in-progress: {CANCEL}\n",
        ]
    return "".join(lines)


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        path = Path(arg)
        before = path.read_text()
        after = add_gate(before)
        yaml.safe_load(after)
        path.write_text(after)
        print(f"{path}: {'gate added' if after != before else 'no changes'}")
