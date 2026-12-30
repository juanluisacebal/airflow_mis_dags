"""Daily allowance of GitHub Actions: costs, gate and queue, against a fake GitHub."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from actions_quota import core
from actions_quota.github import GitHub

REPO = "me/web"
DAY = 18 / 31


def iso(when: datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


def at(day: int, hour: int = 12, minute: int = 0, month: int = 1) -> datetime:
    return datetime(2027, month, day, hour, minute, tzinfo=UTC)


class FakeGitHub:
    def __init__(self):
        self.repos = {REPO: "main"}
        self.data: dict[int, dict] = {}
        self.branches = {"main"}
        self.gate: dict[str, str] = {}
        self.reopens: dict[str, str] = {}
        self.reruns: list[int] = []
        self.broken: set[str] = set()

    def add(self, when, minutes=1, label="ubuntu-latest", branch="main", event="push", blocked=False, path="ci.yml"):
        run_id = len(self.data) + 1
        self.branches.add(branch)
        run = {
            "id": run_id,
            "path": path,
            "head_branch": branch,
            "event": event,
            "created_at": iso(when),
            "run_attempt": 1,
            "status": "completed",
        }
        job = {
            "name": "cupo" if blocked else "build",
            "conclusion": "failure" if blocked else "success",
            "labels": ["ubuntu-slim" if blocked else label],
            "runner_name": "GitHub Actions 1",
            "started_at": iso(when),
            "completed_at": iso(when + timedelta(minutes=minutes)),
        }
        self.data[run_id] = {"run": run, "jobs": [job]}
        return run_id

    def private_repos(self):
        return self.repos

    def runs(self, repo, since):
        return [dict(d["run"]) for d in self.data.values() if repo == REPO and d["run"]["created_at"] >= iso(since)]

    def run(self, repo, run_id):
        return dict(self.data[run_id]["run"])

    def jobs(self, repo, run_id):
        return self.data[run_id]["jobs"]

    def branch_exists(self, repo, branch):
        return branch in self.branches

    def rerun(self, repo, run_id):
        self.reruns.append(run_id)
        self.data[run_id]["run"].update(run_attempt=2, status="in_progress")

    def finish(self, run_id, when, minutes):
        self.data[run_id]["run"]["status"] = "completed"
        job = dict(self.data[run_id]["jobs"][0], name="build", conclusion="success", labels=["ubuntu-latest"])
        job.update(started_at=iso(when), completed_at=iso(when + timedelta(minutes=minutes)))
        self.data[run_id]["jobs"].append(job)

    def set_gate(self, repo, value, reopens=""):
        if repo in self.broken:
            raise RuntimeError("no permission")
        self.gate[repo] = value
        self.reopens[repo] = reopens


@pytest.fixture
def gh():
    return FakeGitHub()


@pytest.mark.parametrize(
    ("labels", "seconds", "usd"),
    [
        (["ubuntu-latest"], 1, 0.006),
        (["ubuntu-latest"], 61, 0.012),
        (["ubuntu-24.04-arm"], 60, 0.005),
        (["ubuntu-slim"], 5, 0.002),
        (["macos-15"], 180, 0.186),
        (["windows-latest"], 30, 0.010),
        (["self-hosted", "nas"], 600, 0),
    ],
)
def test_job_cost(labels, seconds, usd):
    start = at(1)
    job = {"labels": labels, "runner_name": "r", "started_at": iso(start)}
    job["completed_at"] = iso(start + timedelta(seconds=seconds))
    assert core.job_cost(job) == pytest.approx(usd)
    assert core.job_cost({**job, "runner_name": ""}) == 0  # skipped: it never got a runner


def test_overspending_one_day_is_taken_from_the_next(gh):
    state = core.new_state()
    gh.add(at(1, 9), minutes=290)  # 1.74 $: three days
    assert core.tick(gh, state, at(1))["gate"] == core.CLOSED
    assert core.tick(gh, state, at(2))["gate"] == core.CLOSED
    assert core.tick(gh, state, at(3, 0, 5))["balance"] == pytest.approx(3 * DAY - 1.74, abs=0.001)
    assert gh.gate[REPO] == core.OPEN


def test_what_is_not_used_is_kept_for_later(gh):
    assert core.tick(gh, core.new_state(), at(10))["balance"] == pytest.approx(10 * DAY, abs=0.001)


def test_the_new_day_opens_at_one_in_madrid(gh):
    state = core.new_state()
    gh.add(at(1, 9), minutes=100)
    assert core.tick(gh, state, at(1, 23, 50))["gate"] == core.CLOSED  # 00:50 in Madrid
    assert core.tick(gh, state, at(2, 0, 0))["gate"] == core.OPEN  # 01:00 in Madrid


def test_queue_goes_one_by_one_and_only_the_newest_of_each_branch(gh):
    state = core.new_state()
    gh.add(at(1, 9), minutes=97)
    core.tick(gh, state, at(1, 9, 50))
    old = gh.add(at(1, 10), blocked=True, branch="a", event="pull_request")
    pr = gh.add(at(1, 11), blocked=True, branch="a", event="pull_request")
    gone = gh.add(at(1, 11, 5), blocked=True, branch="merged", event="pull_request")
    main = gh.add(at(1, 12), blocked=True)
    gh.branches.discard("merged")
    assert core.tick(gh, state, at(1, 13))["waiting"] == 3
    assert gh.reruns == []

    core.tick(gh, state, at(2, 0, 0))
    assert gh.reruns == [main]  # merged work first
    core.tick(gh, state, at(2, 0, 10))
    assert gh.reruns == [main]  # still running
    gh.finish(main, at(2, 0, 1), minutes=3)
    core.tick(gh, state, at(2, 0, 20))
    assert gh.reruns == [main, pr]
    gh.finish(pr, at(2, 0, 21), minutes=3)
    assert core.tick(gh, state, at(2, 0, 30))["waiting"] == 0
    assert old not in gh.reruns and gone not in gh.reruns


def test_queue_leaves_half_of_the_day_until_the_afternoon(gh):
    state = core.new_state()
    gh.add(at(1, 9), minutes=97)
    core.tick(gh, state, at(1, 9, 50))
    ids = [gh.add(at(1, 10, i), blocked=True, branch=f"b{i}", event="pull_request") for i in range(3)]
    core.tick(gh, state, at(1, 11))
    core.tick(gh, state, at(2, 0, 0))
    gh.finish(ids[0], at(2, 0, 1), minutes=60)  # 0.36 $ of 0.58 $
    assert core.tick(gh, state, at(2, 2))["gate"] == core.OPEN  # new pushes still run
    assert gh.reruns == ids[:1]
    core.tick(gh, state, at(2, 17, 0))  # 18:00 in Madrid
    assert gh.reruns == ids[:2]


def test_queue_survives_the_change_of_month(gh):
    state = core.new_state()
    gh.add(at(31, 9), minutes=3100)
    core.tick(gh, state, at(31, 10))
    run = gh.add(at(31, 11), blocked=True)
    assert core.tick(gh, state, at(31, 12))["gate"] == core.CLOSED
    report = core.tick(gh, state, at(1, 0, 0, month=2))
    assert report["used"] == 0 and gh.reruns == [run]


def test_a_newer_deploy_cancels_the_waiting_one(gh):
    """Re-running the old one would put an old version back in production."""
    state = core.new_state()
    gh.add(at(1, 9), minutes=97)
    core.tick(gh, state, at(1, 9, 50))
    gh.add(at(1, 10), blocked=True)
    core.tick(gh, state, at(1, 11))
    gh.add(at(1, 12), event="workflow_dispatch")
    core.tick(gh, state, at(1, 13))
    core.tick(gh, state, at(3))
    assert gh.reruns == []


def test_run_already_repeated_by_hand_is_not_repeated(gh):
    state = core.new_state()
    gh.add(at(1, 9), minutes=97)
    core.tick(gh, state, at(1, 9, 50))
    run = gh.add(at(1, 10), blocked=True)
    core.tick(gh, state, at(1, 11))
    gh.data[run]["run"]["run_attempt"] = 2
    gh.finish(run, at(1, 11, 5), minutes=2)
    report = core.tick(gh, state, at(2, 0, 0))
    assert gh.reruns == [] and report["waiting"] == 0
    assert report["used"] == pytest.approx(97 * 0.006 + 0.002 + 2 * 0.006, abs=0.001)


def test_total_stays_right_when_old_runs_leave_the_state(gh):
    state = core.new_state()
    for day in range(1, 21):
        gh.add(at(day, 9), minutes=10)
        report = core.tick(gh, state, at(day, 12))
    assert report["used"] == pytest.approx(20 * 0.06, abs=0.001)
    assert len(state["runs"]) < 6


def test_an_old_run_released_from_the_queue_is_counted_once(gh):
    state = core.new_state()
    gh.add(at(1, 9), minutes=750)  # closed until day 8
    core.tick(gh, state, at(1, 10))
    run = gh.add(at(1, 11), blocked=True)
    core.tick(gh, state, at(1, 12))
    core.tick(gh, state, at(8, 0, 0))
    assert gh.reruns == [run]
    gh.finish(run, at(8, 0, 1), minutes=5)
    used = [core.tick(gh, state, at(8, 1) + timedelta(hours=h))["used"] for h in range(0, 60, 6)]
    assert used == [pytest.approx(4.5 + 0.03, abs=0.005)] * len(used)


def test_one_repo_without_permission_does_not_stop_the_rest(gh):
    gh.repos["me/other"] = "main"
    gh.broken.add(REPO)
    state = core.new_state()
    assert core.tick(gh, state, at(1))["errors"] == ["RuntimeError"]
    assert gh.gate == {"me/other": core.OPEN}
    gh.broken.clear()
    core.tick(gh, state, at(1, 13))
    assert gh.gate[REPO] == core.OPEN


def test_client_creates_the_variable_when_it_is_missing(monkeypatch):
    calls = []

    class Reply:
        def __init__(self, status):
            self.status_code = status

        def raise_for_status(self):
            assert self.status_code < 400

    def request(method, url, **kw):
        calls.append((method, url.split("/actions/")[1], kw["json"]["value"]))
        return Reply(404 if method == "PATCH" else 201)

    client = GitHub("t")
    monkeypatch.setattr(client.http, "request", request)
    client.set_gate(REPO, "agotado", "02/01/2027")
    assert calls == [
        ("PATCH", "variables/CI_CUPO_HASTA", "02/01/2027"),
        ("POST", "variables", "02/01/2027"),
        ("PATCH", "variables/CI_CUPO", "agotado"),
        ("POST", "variables", "agotado"),
    ]
    assert "@" not in client.http.headers["User-Agent"]


@pytest.mark.parametrize(
    ("now", "used", "expected"),
    [
        (at(1), DAY * 1.5, "02/01/2027, 1:00 (hora de Madrid)"),
        (at(1), DAY * 3.5, "04/01/2027, 1:00 (hora de Madrid)"),
        (at(30), 18.0, "01/02/2027, 1:00 (hora de Madrid)"),
        (at(31), 19.0, "01/02/2027, 1:00 (hora de Madrid)"),
        (at(10, month=7), DAY * 10.5, "11/07/2027, 2:00 (hora de Madrid)"),
    ],
)
def test_reopening(now, used, expected):
    assert core.notice(core.reopening(now, used, 18)) == expected


def test_the_date_moves_when_more_is_spent_with_the_gate_closed(gh):
    state = core.new_state()
    gh.add(at(1, 8), minutes=100)  # 0.60 $
    assert core.tick(gh, state, at(1, 9))["reopens"].startswith("02/01/2027")
    assert gh.reopens[REPO].startswith("02/01/2027")
    gh.add(at(1, 10), minutes=150)  # 1.50 $ in total
    core.tick(gh, state, at(1, 11))
    assert gh.reopens[REPO].startswith("03/01/2027")
    assert core.tick(gh, state, at(3, 9))["reopens"] == ""
    assert gh.gate[REPO] == core.OPEN
