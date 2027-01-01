"""The router on Airflow Variables: configuration, keys and usage."""

from __future__ import annotations

import logging
import os
from pathlib import Path

from airflow.sdk import Variable, get_current_context

from ai_router.config import CONFIG_VARIABLE, USAGE_VARIABLE, first_config
from ai_router.core import Result, Router
from ai_router.remote import RemoteRouter
from ai_router.stats import Stats

log = logging.getLogger(__name__)


def _stats() -> Stats:
    """In the logs folder, the one that Airflow already keeps on the disk of the server."""
    logs = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow")) / "logs"
    try:
        dag = get_current_context()["dag"].dag_id
    except Exception:  # outside a task
        dag = ""
    return Stats(logs / "ai_router" if logs.is_dir() else None, dag)


def router() -> Router | RemoteRouter:
    """The shared service if the Variable `ai_router_url` has its address; if it is empty, the router of here."""
    if url := (Variable.get("ai_router_url", default="") or "").strip():
        return RemoteRouter(url, (Variable.get("ai_router_token", default="") or "").strip())
    cfg = Variable.get(CONFIG_VARIABLE, default=None, deserialize_json=True)
    if cfg is None:
        # First run: create the Variable so it can be edited in the UI. The models that devocionales_config had
        # until now are kept.
        cfg = first_config(Variable.get("devocionales_config", default=None, deserialize_json=True))
        Variable.set(CONFIG_VARIABLE, cfg, serialize_json=True)
        log.info("Created Variable %s", CONFIG_VARIABLE)
    stats = _stats()

    def save(usage: dict) -> None:
        Variable.set(USAGE_VARIABLE, usage, serialize_json=True)
        stats.state(cfg, usage)

    return Router(
        cfg,
        get_key=lambda name: (Variable.get(name, default="") or "").strip(),
        load=lambda: Variable.get(USAGE_VARIABLE, default={}, deserialize_json=True) or {},
        save=save,
        record=stats.call,
    )


def run(alias: str, prompt: str, **params) -> Result:
    """See Router.run. Raises core.Unavailable (with retry_at) when no free route can answer now."""
    return router().run(alias, prompt, **params)
