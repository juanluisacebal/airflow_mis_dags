"""Airflow Variables of the devotionals DAGs (settings, secrets and the registry of processed episodes)."""

from __future__ import annotations

import logging

from airflow.sdk import Variable

from devocionales.config import (
    BATCH_VARIABLE,
    CONFIG_VARIABLE,
    SECRET_VARIABLES,
    STATE_VARIABLE,
    Secrets,
    Settings,
    apply_temporary,
)

log = logging.getLogger(__name__)


def load_settings() -> Settings:
    raw = Variable.get(CONFIG_VARIABLE, default=None, deserialize_json=True)
    cfg = Settings.from_dict(raw)
    if raw is None:
        # First run: create the Variable with the defaults so it can be edited in the UI.
        Variable.set(CONFIG_VARIABLE, cfg.to_dict(), serialize_json=True)
        log.info("Created Variable %s with the default settings", CONFIG_VARIABLE)
    elif "rss_url" not in cfg.extra.get("_filled", []):
        # The Variable was created while the RSS was not known yet: take the feed once from the code
        # defaults. "_filled" records it, so emptying rss_url later in the UI really disables the RSS.
        filled = cfg.fill_unset(("rss_url",))
        cfg.extra["_filled"] = sorted(set(cfg.extra.get("_filled", [])) | {"rss_url"})
        Variable.set(CONFIG_VARIABLE, cfg.to_dict(), serialize_json=True)
        log.info("Variable %s updated from code defaults: %s", CONFIG_VARIABLE, filled or "nothing to fill")
    # After any write-back above, so the Variable keeps the normal values at the top level.
    cfg = apply_temporary(cfg)
    cfg.fill_addresses()
    return cfg


def load_secrets() -> Secrets:
    values = {k: (Variable.get(v, default="") or "").strip() for k, v in SECRET_VARIABLES.items()}
    # Only names and lengths: an empty or very short value (Airflow warns "too short" and does not mask
    # it) is a secret set wrong on the server.
    log.info("Secret Variables (length): %s", {SECRET_VARIABLES[k]: len(v) for k, v in values.items()})
    return Secrets(**values)


def load_state() -> dict:
    return Variable.get(STATE_VARIABLE, default={}, deserialize_json=True) or {}


def save_entry(key: str, entry: dict) -> None:
    state = load_state()
    state[key] = entry
    Variable.set(STATE_VARIABLE, state, serialize_json=True)


def load_batch() -> dict:
    return Variable.get(BATCH_VARIABLE, default={}, deserialize_json=True) or {}


def save_batch(batch: dict) -> None:
    Variable.set(BATCH_VARIABLE, batch, serialize_json=True)
