"""Devotionals of Paz y Esperanza Albacete: new episode -> transcript -> key points -> article PR on the web.

Every hour (Europe/Madrid) it looks for new episodes in:
  - the RSS feed of the show on Spotify for Creators (Variable devocionales_config.rss_url; if it is
    empty the run just logs that there is no feed), and
  - the inbox of admin.pazyesperanzaalbacete.es («Subir devocional»).
Each new episode is transcribed by the `transcriber` service of this stack (faster-whisper medium); Gemini
Flash fixes misheard words of the transcript (and nothing else), writes 5-8 key points with the Bible books
and topics, and reviews that summary against the transcript in a second prompt. The result is published as a
Markdown article through a pull request on the web repo, merged automatically when the guards pass
(otherwise it stays open for review).

The Airflow UI shows this code to every GitHub login, so it holds no secrets: settings are in the
Variable devocionales_config and the API keys/tokens in masked Variables from the server environment.
Processed episodes are kept in the Variable devocionales_state so nothing is published twice.
Devotionals hidden in the web admin are never reprocessed; deleted ones are processed again from scratch.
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


@dag(
    dag_id="devocionales_pipeline",
    schedule=CronTriggerTimetable("0 * * * *", timezone="Europe/Madrid"),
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
        # Hidden/deleted devotionals from the web admin. If the web cannot be read, nothing already
        # published is regenerated (a hidden one must never come back).
        control = pipeline.web_control(cfg, secrets)

        def redo(k: str, v: dict) -> bool:
            if not (k.startswith("rss:") and v.get("pr") and control is not None):
                return False  # inbox audio is gone once published
            aid = v.get("id") or pipeline.article_id(cfg, k, v.get("title", ""), v.get("date", ""))
            if aid in control["ocultos"]:
                return False
            # Only a devotional deleted in the admin is processed again: published ones are never
            # regenerated on their own, whatever changes in the code.
            deleted = control["eliminados"].get(aid, "")
            if deleted and deleted > v.get("at", ""):
                log.info("%s was deleted in the admin: processing it again from the audio", aid)
                pipeline.forget_transcript(k)
                return True
            return False

        done = {
            k: v
            for k, v in state.items()
            if (v.get("status") not in retry or v.get("attempts", 0) >= MAX_ATTEMPTS) and not redo(k, v)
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
