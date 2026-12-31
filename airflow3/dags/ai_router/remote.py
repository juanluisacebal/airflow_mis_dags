"""Client of the AI router service: the one that every project shares, with its own keys, models and limits.

Same methods as core.Router, so the DAGs do not know which one they use (see variables.router)."""

from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta
from functools import cached_property

import requests

from ai_router.core import Result, RouterError, Unavailable

TIMEOUT = (10, 3600)  # the service may wait for busy models, some minutes each time
RETRY = timedelta(minutes=10)  # when the service does not answer


class RemoteRouter:
    def __init__(self, url: str, token: str):
        self.url, self.token = url.rstrip("/"), token

    def _call(self, method: str, path: str, **kw) -> dict:
        head = {"Authorization": f"Bearer {self.token}"}
        try:
            r = requests.request(method, self.url + path, headers=head, timeout=TIMEOUT, **kw)
            data = r.json()
        except (requests.RequestException, ValueError) as exc:
            raise Unavailable(f"AI router: {type(exc).__name__}", datetime.now(UTC) + RETRY) from exc
        if r.status_code == 200:
            return data
        detail = str(data.get("detail") or data.get("error"))[:300]
        if r.status_code == 503 and data.get("retry_at"):
            raise Unavailable(detail, datetime.fromisoformat(data["retry_at"]), data.get("daily") is True)
        raise RouterError(f"AI router: {r.status_code} {detail}")

    @cached_property
    def _me(self) -> dict:
        return self._call("GET", "/v1/me")

    @property
    def cfg(self) -> dict:
        """What the DAGs read of the configuration: the aliases and the daily units of the providers."""
        providers = {name: {"units_per_day": n} for name, n in self._me["units_per_day"].items()}
        return {"aliases": self._me["aliases"], "providers": providers}

    def out_today(self, kind: str) -> dict[str, str]:
        return self._call("GET", "/v1/me")["out_today"][kind]

    def run(self, alias: str, prompt: str, *, route: str = "", **params) -> Result:
        d = self._call("POST", "/v1/run", json={"alias": alias, "prompt": prompt, "route": route, **params})
        image = base64.b64decode(d.get("image") or "")
        return Result(d["route"], d.get("text", ""), image, d["units"], d["measured"])
