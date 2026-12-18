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

from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from devocionales import pipeline
from devocionales.ai import LLMUnavailable
from devocionales.sources import Episode
from devocionales.variables import load_secrets, load_settings, load_state, save_entry

log = logging.getLogger(__name__)
MAX_ATTEMPTS = 3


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
        pipeline.apply_web_settings(cfg, control)

        def redo(k: str, v: dict) -> bool:
            if not (k.startswith("rss:") and v.get("pr") and control is not None):
                return False  # inbox audio is gone once published
            aid = v.get("id") or pipeline.article_id(cfg, k, v.get("title", ""), v.get("date", ""))
            # «Regenerar» in the admin: a new version while the current one stays visible. Also for hidden
            # ones (they stay hidden: that flag lives in the web), and before the backlog.
            asked = control.get("regenerar", {}).get(aid, "")
            if asked and asked > v.get("at", ""):
                log.info("%s: regenerate requested in the admin, processing it again first", aid)
                pipeline.forget_transcript(k)
                first.add(k)
                return True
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

        first: set[str] = set()
        done = {
            k: v
            for k, v in state.items()
            if (v.get("status") not in retry or v.get("attempts", 0) >= MAX_ATTEMPTS) and not redo(k, v)
        }
        return [e.to_dict() for e in pipeline.discover(cfg, secrets, done, first)]

    # One episode at a time: transcription takes most of the CPU of the server.
    @task(max_active_tis_per_dagrun=1, execution_timeout=timedelta(hours=8))
    def process(episode: dict) -> dict:
        ep = Episode.from_dict(episode)
        cfg, secrets = load_settings(), load_secrets()
        pipeline.apply_web_settings(cfg, pipeline.web_control(cfg, secrets))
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

    @task(trigger_rule="all_done")
    def report(results=None) -> None:
        """Status for the «Zona técnica» of the web admin: this run, what waits for review or failed, and the
        Gemini models out of quota."""
        cfg, secrets = load_settings(), load_secrets()
        state = load_state()
        keep = ("status", "title", "pr", "error", "attempts")
        pending = [
            {"key": k, **{f: v.get(f) for f in keep if v.get(f)}}
            for k, v in state.items()
            if v.get("status") in {"review", "failed", "deferred"}
        ]
        try:  # failed or skipped episodes leave no result
            done = [r for r in (results or []) if isinstance(r, dict)]
        except Exception:
            done = []
        for r in done:
            r["title"] = state.get(r.get("key", ""), {}).get("title", "")
        pipeline.report_status(
            cfg,
            secrets,
            "pipeline",
            {"pasada": done, "pendientes": pending[:30], "gemini_agotados": pipeline.exhausted_until()},
        )

    report(process.expand(episode=discover()))


devocionales_pipeline()
