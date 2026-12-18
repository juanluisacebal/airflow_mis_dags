"""Devotionals of Paz y Esperanza Albacete: new episode -> transcript -> key points -> article PR on the web.

Twice a day (07:00 and 19:00 Europe/Madrid) it looks for new episodes in:
  - the RSS feed of the show on Spotify for Creators (Variable devocionales_config.rss_url; if it is
    empty the run just logs that there is no feed), and
  - the inbox of admin.pazyesperanzaalbacete.es («Subir devocional»).
Each new episode is transcribed by the `transcriber` service of this stack (faster-whisper medium),
summarized in 5-8 key points by Gemini Flash and published as a Markdown article through a pull request
on the web repo, merged automatically when the guards pass (otherwise it stays open for review).

The Airflow UI shows this code to every GitHub login, so it holds no secrets: settings are in the
Variable devocionales_config and the API keys/tokens in masked Variables from the server environment.
Processed episodes are kept in the Variable devocionales_state so nothing is published twice.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.sdk import Variable, dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from devocionales import pipeline
from devocionales.ai import LLMUnavailable
from devocionales.config import CONFIG_VARIABLE, SECRET_VARIABLES, STATE_VARIABLE, Secrets, Settings
from devocionales.sources import Episode

log = logging.getLogger(__name__)
MAX_ATTEMPTS = 3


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
    return cfg


def load_secrets() -> Secrets:
    return Secrets(**{k: (Variable.get(v, default="") or "").strip() for k, v in SECRET_VARIABLES.items()})


def load_state() -> dict:
    return Variable.get(STATE_VARIABLE, default={}, deserialize_json=True) or {}


def save_entry(key: str, entry: dict) -> None:
    state = load_state()
    state[key] = entry
    Variable.set(STATE_VARIABLE, state, serialize_json=True)


@dag(
    dag_id="devocionales_pipeline",
    schedule=CronTriggerTimetable("0 7,19 * * *", timezone="Europe/Madrid"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["pazyesperanza", "devocionales"],
    default_args={"owner": "juanluisacebal", "retries": 1, "retry_delay": timedelta(minutes=10)},
    doc_md=__doc__,
)
def devocionales_pipeline():
    @task
    def discover() -> list[dict]:
        cfg, secrets = load_settings(), load_secrets()
        if missing := secrets.missing():
            log.warning("Missing secret Variables (set them on the server): %s", ", ".join(missing))
        state = load_state()
        retry = {"failed", "deferred"}
        done = {
            k: v
            for k, v in state.items()
            if (v.get("status") not in retry or v.get("attempts", 0) >= MAX_ATTEMPTS)
            # Published RSS articles made with older metadata are regenerated (inbox audio is gone by then).
            and not (k.startswith("rss:") and v.get("pr") and v.get("metadata_version", 1) < cfg.metadata_version)
        }
        return [e.to_dict() for e in pipeline.discover(cfg, secrets, done)]

    # One episode at a time: transcription takes most of the CPU of the server.
    @task(max_active_tis_per_dagrun=1, execution_timeout=timedelta(hours=8))
    def process(episode: dict) -> dict:
        ep = Episode.from_dict(episode)
        cfg, secrets = load_settings(), load_secrets()
        log.info("Processing %s (%s, %s)", ep.title, ep.source, ep.date)
        try:
            entry = pipeline.process(ep, cfg, secrets)
        except LLMUnavailable as exc:
            # Rate limit / outage of the LLM: not counted as an attempt, retried in the next run.
            prev = load_state().get(ep.key, {})
            save_entry(ep.key, {**prev, "status": "deferred", "title": ep.title, "error": str(exc)[:300]})
            log.warning("Summary deferred to the next run for %s: %s", ep.key, exc)
            return {"key": ep.key, "status": "deferred", "pr": ""}
        except Exception as exc:
            prev = load_state().get(ep.key, {})
            attempts = prev.get("attempts", 0) + 1
            save_entry(ep.key, {"status": "failed", "attempts": attempts, "title": ep.title, "error": str(exc)[:300]})
            if attempts >= MAX_ATTEMPTS:
                pipeline.report_failure(ep, cfg, secrets, str(exc))
                log.error("Giving up on %s after %d attempts", ep.key, attempts)
            raise
        save_entry(ep.key, entry)
        return {"key": ep.key, "status": entry["status"], "pr": entry["pr"]}

    process.expand(episode=discover())


devocionales_pipeline()
