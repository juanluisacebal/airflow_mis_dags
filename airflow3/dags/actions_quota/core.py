"""Rules of the daily allowance. No network and no Airflow here, so the tests can replay a whole month."""

from __future__ import annotations

import calendar
import math
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

MADRID = ZoneInfo("Europe/Madrid")
CLOSED, OPEN = "agotado", "abierto"
GATE_JOB = "cupo"

# Included compute usage of GitHub Pro. It is money, not minutes: 3,000 minutes only if all of them are Linux.
# https://docs.github.com/en/billing/concepts/product-billing/github-actions
MONTHLY_USD = 18.0
# Dollars per minute of the standard runners, first match wins.
# https://docs.github.com/en/billing/reference/actions-runner-pricing
PRICES = (("macos", 0.062), ("windows", 0.010), ("slim", 0.002), ("arm", 0.005), ("", 0.006))
# Until this hour (Madrid) the queue may use only half of what the day started with.
RESERVE_UNTIL_HOUR = 18
# A released run that is still going after this long no longer holds the queue.
RELEASE_TIMEOUT = timedelta(hours=1)
WINDOW = timedelta(days=2)


def parse(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def job_cost(job: dict) -> float:
    """Dollars of one finished job: rounded up to the minute, free on self-hosted runners or when skipped."""
    labels = " ".join(job.get("labels") or []).lower()
    if not job.get("runner_name") or not job.get("completed_at") or "self-hosted" in labels:
        return 0.0
    seconds = (parse(job["completed_at"]) - parse(job["started_at"])).total_seconds()
    price = next(p for key, p in PRICES if key in labels)
    return max(0, math.ceil(seconds / 60)) * price


def run_cost(run: dict, jobs: list[dict], month: str) -> float:
    if run["path"].startswith(("dynamic/dependabot/", "dynamic/pages/")):  # always free
        return 0.0
    return sum(job_cost(j) for j in jobs if (j.get("started_at") or "").startswith(month))


def allowance(now: datetime, monthly: float) -> float:
    """What may have been spent by the end of today. The billing day is UTC: it starts at 1:00 in Madrid
    in winter and at 2:00 in summer."""
    now = now.astimezone(UTC)
    return monthly * now.day / calendar.monthrange(now.year, now.month)[1]


def reopening(now: datetime, used: float, monthly: float) -> datetime:
    """When there will be balance again if nothing else is spent: the first later day of the month whose share is
    above what is already used, or the first day of the next month."""
    day = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    month = day.month
    while True:
        day += timedelta(days=1)
        if day.month != month or allowance(day, monthly) > used:
            return day


def notice(when: datetime) -> str:
    """The text that the failed job shows."""
    local = when.astimezone(MADRID)
    return f"{local:%d/%m/%Y}, {local.hour}:{local:%M} (hora de Madrid)"


def is_blocked(run: dict, jobs: list[dict]) -> bool:
    return run["run_attempt"] == 1 and any(
        j["name"].split(" / ")[-1] == GATE_JOB and j["conclusion"] == "failure" for j in jobs
    )


def group(run: dict) -> tuple:
    """Runs that replace each other: the same workflow on the same pull request branch, or on the same branch."""
    return run["path"], run["head_branch"], run["event"] == "pull_request"


def new_state() -> dict:
    # runs: "repo/id" -> [created, attempt, finished, usd]. base: dollars of runs too old to look at again.
    return {"month": "", "base": 0.0, "runs": {}, "waiting": {}, "gate": {}, "released": None, "day": "", "opening": 0}


def spent(state: dict) -> float:
    return state["base"] + sum(r[3] for r in state["runs"].values())


def _scan(gh, state: dict, repo: str, run: dict) -> None:
    key = f"{repo}/{run['id']}"
    done = run["status"] == "completed"
    known = state["runs"].get(key)
    if known and known[1:3] == [run["run_attempt"], True] and done:
        return
    jobs = gh.jobs(repo, run["id"])
    state["runs"][key] = [run["created_at"], run["run_attempt"], done, run_cost(run, jobs, state["month"])]
    if done and is_blocked(run, jobs):
        fields = ("id", "path", "head_branch", "event", "created_at", "run_attempt")
        state["waiting"][key] = {"repo": repo, **{f: run[f] for f in fields}}


def _drop_superseded(state: dict, repo: str, runs: list[dict]) -> None:
    for key, w in list(state["waiting"].items()):
        if w["repo"] != repo:
            continue
        rerun = any(r["id"] == w["id"] and r["run_attempt"] > 1 for r in runs)
        newer = any(group(r) == group(w) and r["created_at"] > w["created_at"] for r in runs)
        if rerun or newer:
            del state["waiting"][key]


def _release(gh, state: dict, now: datetime, default_branches: dict) -> dict | None:
    """Re-run the next waiting run, if the previous one has finished. At most one per call."""
    prev = state["released"]
    if prev and now - parse(prev["at"]) < RELEASE_TIMEOUT:
        if gh.run(prev["repo"], prev["id"])["status"] != "completed":
            return None
    state["released"] = None

    def order(w: dict) -> tuple:  # what is already merged first, then the oldest
        return w["head_branch"] != default_branches.get(w["repo"]), w["created_at"]

    for w in sorted(state["waiting"].values(), key=order):
        key = f"{w['repo']}/{w['id']}"
        if w["repo"] not in default_branches:  # no longer covered by the token
            del state["waiting"][key]
            continue
        run = gh.run(w["repo"], w["id"])
        gone = run["run_attempt"] > 1 or not gh.branch_exists(w["repo"], w["head_branch"])
        if not gone:
            gh.rerun(w["repo"], w["id"])
            state["released"] = {"repo": w["repo"], "id": w["id"], "at": now.isoformat()}
        del state["waiting"][key]
        if not gone:
            return w
    return None


def tick(gh, state: dict, now: datetime, monthly: float = MONTHLY_USD) -> dict:
    """One pass: measure, open or close the gate of every repo and release at most one waiting run."""
    now = now.astimezone(UTC)
    month = now.strftime("%Y-%m")
    since = now - WINDOW
    if state.get("last"):
        since = min(since, parse(state["last"]) - timedelta(hours=1))
    else:
        since = parse(f"{month}-01T00:00:00Z")
    if state["month"] != month:
        state.update(month=month, base=0.0, runs={})

    repos = gh.private_repos()
    for repo in repos:
        runs = gh.runs(repo, since)
        for run in runs:
            _scan(gh, state, repo, run)
        _drop_superseded(state, repo, runs)
    if state["released"]:  # it may be older than the window
        rel = state["released"]
        _scan(gh, state, rel["repo"], gh.run(rel["repo"], rel["id"]))

    limit = (since - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rel = state["released"]
    keep = f"{rel['repo']}/{rel['id']}" if rel else ""  # still read on every pass: folded, it would add up each time
    for key, r in list(state["runs"].items()):
        if r[0] < limit and r[2] and key != keep:
            state["base"] += r[3]
            del state["runs"][key]

    used = spent(state)
    balance = allowance(now, monthly) - used
    today = now.strftime("%Y-%m-%d")
    if state["day"] != today:
        state.update(day=today, opening=balance)

    gate, errors = OPEN if balance > 0 else CLOSED, []
    reopens = "" if gate == OPEN else notice(reopening(now, used, monthly))
    wanted = f"{gate} {reopens}".strip()
    for repo in repos:
        if state["gate"].get(repo) != wanted:
            try:
                gh.set_gate(repo, gate, reopens)
                state["gate"][repo] = wanted
            except Exception as exc:  # one repo must not leave the others with the old value
                errors.append(type(exc).__name__)

    floor = state["opening"] / 2 if now.astimezone(MADRID).hour < RESERVE_UNTIL_HOUR else 0
    released = _release(gh, state, now, repos) if balance > max(0, floor) else None
    state["last"] = now.isoformat()
    return {
        "used": round(used, 3),
        "balance": round(balance, 3),
        "gate": gate,
        "reopens": reopens,
        "waiting": len(state["waiting"]),
        "released": bool(released),
        "errors": errors,
    }
