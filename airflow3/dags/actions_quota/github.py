"""The few GitHub calls that the quota needs."""

from __future__ import annotations

from datetime import datetime

import requests

GATE_VARIABLE = "CI_CUPO"
REOPENS_VARIABLE = "CI_CUPO_HASTA"


class GitHub:
    def __init__(self, token: str, api: str = "https://api.github.com"):
        self.api = api
        self.http = requests.Session()
        self.http.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "actions-quota/1.0 (+https://juanluisacebal.com)",
            }
        )

    def _call(self, method: str, path: str, ok: tuple = (), **kw) -> requests.Response:
        r = self.http.request(method, f"{self.api}{path}", timeout=30, **kw)
        if r.status_code not in ok:
            r.raise_for_status()
        return r

    def _pages(self, path: str, key: str | None = None, **params) -> list[dict]:
        out, page = [], 1
        while True:
            data = self._call("GET", path, params={**params, "per_page": 100, "page": page}).json()
            items = data[key] if key else data
            out += items
            if len(items) < 100:
                return out
            page += 1

    def private_repos(self) -> dict[str, str]:
        """Repos that the token covers -> default branch. Public ones are free, so they stay out."""
        repos = self._pages("/user/repos", visibility="private", affiliation="owner")
        return {r["full_name"]: r["default_branch"] for r in repos if r["private"] and not r["archived"]}

    def runs(self, repo: str, since: datetime) -> list[dict]:
        created = f">={since:%Y-%m-%dT%H:%M:%SZ}"
        return self._pages(f"/repos/{repo}/actions/runs", "workflow_runs", created=created)

    def run(self, repo: str, run_id: int) -> dict:
        return self._call("GET", f"/repos/{repo}/actions/runs/{run_id}").json()

    def jobs(self, repo: str, run_id: int) -> list[dict]:
        return self._pages(f"/repos/{repo}/actions/runs/{run_id}/jobs", "jobs", filter="all")

    def branch_exists(self, repo: str, branch: str) -> bool:
        return self._call("GET", f"/repos/{repo}/branches/{branch}", ok=(404,)).status_code != 404

    def rerun(self, repo: str, run_id: int) -> None:
        self._call("POST", f"/repos/{repo}/actions/runs/{run_id}/rerun")

    def set_gate(self, repo: str, value: str, reopens: str = "") -> None:
        """The date goes first, so that a job that finds the gate closed can always show it."""
        if reopens:
            self._set_variable(repo, REOPENS_VARIABLE, reopens)
        self._set_variable(repo, GATE_VARIABLE, value)

    def _set_variable(self, repo: str, name: str, value: str) -> None:
        body = {"name": name, "value": value}
        path = f"/repos/{repo}/actions/variables"
        if self._call("PATCH", f"{path}/{name}", ok=(404,), json=body).status_code == 404:
            self._call("POST", path, json=body)
