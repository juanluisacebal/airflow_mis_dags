"""Devotionals of Paz y Esperanza Albacete: new episode -> transcript -> key points -> article PR on the web.

Every hour (Europe/Madrid) it looks for new episodes in:
  - the RSS feed of the show on Spotify for Creators (Variable devocionales_config.rss_url; if it is
    empty the run just logs that there is no feed), and
  - the inbox of the web admin («Subir devocional»).
Each new episode is transcribed by the `transcriber` service of this stack (faster-whisper medium); the AI
router (Variable ai_router_config; Gemini by default) fixes misheard words of the transcript (and nothing
else), writes 5-8 key points with the Bible books and topics, and reviews that summary against the transcript
in a second prompt. The result is published as a Markdown article through a pull request on the web repo,
merged automatically when the guards pass (otherwise it stays open for review).

The Airflow UI shows this code to every GitHub login, so it holds no secrets: settings are in the
Variable devocionales_config and the API keys/tokens in masked Variables from the server environment.
Processed episodes are kept in the Variable devocionales_state so nothing is published twice.
While batching is on (devocionales_config.batch_every_days / batch_until), new devotionals are processed
only every few days and go out together in one pull request (Variable devocionales_lote), so the web CI runs
once per batch instead of once per devotional.
Task `audios`: the RSS audio is ALAC (only Safari plays it); the transcriber turns it into AAC and the run
uploads that copy to the web, a few devotionals per run (no PR).
Devotionals hidden in the web admin are never reprocessed; deleted ones are processed again from scratch.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from ai_router.core import Unavailable
from ai_router.variables import router
from devocionales import pipeline
from devocionales.sources import Episode
from devocionales.variables import load_batch, load_secrets, load_settings, load_state, save_batch, save_entry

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
        if missing := cfg.missing():
            log.warning("Set these in the Variable devocionales_config (nothing done): %s", ", ".join(missing))
            return []
        state = load_state()
        # "lote": committed to a batch whose PR was never opened (the run broke): processed again.
        retry = {"failed", "deferred", "lote"}
        if pipeline.batching(cfg):
            batch = load_batch()
            if not pipeline.batch_due(cfg, batch.get("last", "")):
                log.info(
                    "Batching: last batch PR at %s, next one %d days later; nothing processed now",
                    batch.get("last"),
                    cfg.batch_every_days,
                )
                return []
            batch["branch"] = f"devocionales/lote-{datetime.now(UTC):%Y-%m-%d-%H%M}"
            save_batch(batch)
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
        batch = load_batch().get("branch", "") if pipeline.batching(cfg) else ""
        models = router()  # outside the try: a mistake in ai_router_config is not a failed attempt of the episode
        try:
            entry = pipeline.process(ep, cfg, secrets, models, batch=batch)
        except Unavailable as exc:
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
        # The PR body and the inbox id of a batch entry go to the report task only (not to the registry).
        out = {"key": ep.key, "status": entry["status"], "pr": entry["pr"]}
        if entry.get("batch"):
            out.update({k: entry.pop(k) for k in ("body", "inbox_id")}, batch=entry["batch"])
            out.update(title=entry["title"], problems=entry["problems"])
        save_entry(ep.key, entry)
        return out

    @task(trigger_rule="all_done")
    def report(results=None) -> None:
        """Status for the «Zona técnica» of the web admin: this run, what waits for review or failed, and the
        Gemini models out of quota."""
        cfg, secrets = load_settings(), load_secrets()
        try:  # failed or skipped episodes leave no result
            done = [r for r in (results or []) if isinstance(r, dict)]
        except Exception:
            done = []
        batch = load_batch()
        if entries := [r for r in done if r.get("batch") and r["batch"] == batch.get("branch")]:
            pr, status = pipeline.publish_batch(cfg, secrets, batch["branch"], entries)
            state = load_state()
            for r in entries:
                r.update(status=status, pr=pr["html_url"])
                save_entry(r["key"], {**state.get(r["key"], {}), "status": status, "pr": pr["html_url"]})
                for k in ("body", "inbox_id", "batch", "problems"):
                    r.pop(k, None)
            save_batch({"branch": "", "last": datetime.now(UTC).isoformat(timespec="seconds")})
        state = load_state()
        keep = ("status", "title", "pr", "error", "attempts")
        pending = [
            {"key": k, **{f: v.get(f) for f in keep if v.get(f)}}
            for k, v in state.items()
            if v.get("status") in {"review", "failed", "deferred"}
        ]
        for r in done:
            r["title"] = state.get(r.get("key", ""), {}).get("title", "")
        pipeline.report_status(
            cfg,
            secrets,
            "pipeline",
            {"pasada": done, "pendientes": pending[:30], "gemini_agotados": router().out_today("text")},
        )

    # Independent of the episodes (and of the batches: it opens no PR): AAC copies of the published audio.
    @task(execution_timeout=timedelta(minutes=40))
    def audios() -> list[dict]:
        cfg, secrets = load_settings(), load_secrets()
        if not secrets.inbox_token:
            log.warning("Missing Variable devocionales_inbox_token: no AAC audio")
            return []
        return pipeline.convert_audios(cfg, secrets, cfg.audios_per_run)

    report(process.expand(episode=discover()))
    audios()


devocionales_pipeline()
