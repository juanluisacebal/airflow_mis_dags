"""Usage history for the statistics page: files in a local folder that the page only reads. Free of Airflow.

usage-YYYY-MM.jsonl: one line per call, also the refused ones. state.json: free limits and counters of today.
Never prompts, answers, error texts, keys, the names of their Variables or addresses. A failure to write here is
only logged: it must not stop a DAG."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

log = logging.getLogger(__name__)

PROVIDER_FIELDS = ("free", "allow_paid", "reset_tz", "rpd", "rpm", "units_per_day")
MODEL_FIELDS = ("rpd", "rpm", "units")


def limits(cfg: dict) -> dict:
    """The configuration without addresses or key names: only the fields listed above go out."""
    return {
        name: {
            **{k: p[k] for k in PROVIDER_FIELDS if k in p},
            "models": {
                m: {k: o[k] for k in MODEL_FIELDS if k in (o or {})} for m, o in (p.get("models") or {}).items()
            },
        }
        for name, p in cfg["providers"].items()
    }


class Stats:
    """`folder` None: nothing is written."""

    def __init__(self, folder: Path | None, dag: str = ""):
        self.folder, self.dag = folder, dag

    def call(self, alias: str, route: str, result: str, seconds: float, units: float) -> None:
        """`result`: "ok" or the reason of the ProviderError (daily, rate, busy, auth, bad)."""
        now = datetime.now(UTC)
        row = {
            "at": now.isoformat(timespec="seconds"),
            "dag": self.dag,
            "alias": alias,
            "route": route,
            "result": result,
            "s": round(seconds, 1),
            "units": round(units, 1),
        }
        # One write in append mode: two tasks at once do not mix their lines.
        self._try(lambda: self._append(f"usage-{now:%Y-%m}.jsonl", json.dumps(row) + "\n"))

    def state(self, cfg: dict, usage: dict) -> None:
        data = {
            "at": datetime.now(UTC).isoformat(timespec="seconds"),
            "providers": limits(cfg),
            "aliases": {name: a["routes"] for name, a in cfg["aliases"].items()},
            "day": usage.get("day") or {},
            "rest": usage.get("rest") or {},
        }
        self._try(lambda: self._replace("state.json", json.dumps(data)))

    def _try(self, write) -> None:
        if self.folder is None:
            return
        try:
            self.folder.mkdir(mode=0o700, exist_ok=True)
            write()
        except OSError as exc:
            log.warning("Usage statistics not written: %s", exc)

    def _append(self, name: str, line: str) -> None:
        fd = os.open(self.folder / name, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, line.encode())
        finally:
            os.close(fd)

    def _replace(self, name: str, text: str) -> None:
        tmp = self.folder / f".{name}.{os.getpid()}"
        tmp.write_text(text)
        tmp.replace(self.folder / name)
