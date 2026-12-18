"""Steps of the devotionals pipeline, free of Airflow so they can be tested on their own.

The DAG (devocionales_pipeline.py) only wires these functions to Airflow Variables and tasks.
"""

from __future__ import annotations

import hashlib
import json
import logging
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import requests

from devocionales import ai, publish, sources
from devocionales.config import Secrets, Settings
from devocionales.sources import Episode

log = logging.getLogger(__name__)


def discover(cfg: Settings, secrets: Secrets, processed: dict) -> list[Episode]:
    """New episodes from the RSS feed and the inbox that are not in the processed registry."""
    found: list[Episode] = []
    if cfg.rss_url:
        try:
            # Newest first, so a back catalogue fills the web from the latest devotional backwards.
            found += sources.fetch_rss(cfg.rss_url, cfg.rss_since)[::-1]
        except Exception:
            log.exception("Could not read the RSS feed; continuing with the inbox")
    else:
        log.info("No RSS feed configured (devocionales_config.rss_url is empty): only the inbox is checked")
    if cfg.inbox_url and secrets.inbox_token:
        try:
            # Uploads from the admin go before the RSS back catalogue.
            found = sources.Inbox(cfg.inbox_url, secrets.inbox_token).pending() + found
        except Exception:
            log.exception("Could not read the inbox")
    elif cfg.inbox_url:
        log.warning("Inbox skipped: Variable devocionales_inbox_token is not set")

    new = [e for e in found if e.key not in processed]
    log.info("Found %d episodes, %d new; processing up to %d", len(found), len(new), cfg.max_episodes_per_run)
    return new[: cfg.max_episodes_per_run]


def article_path(cfg: Settings, ep: Episode) -> tuple[str, str]:
    """(file path in the web repo, branch name). Stable for a given episode, so reruns reuse them."""
    slug = publish.slugify(publish.display_title(ep.title, cfg.title_suffix_pattern))
    tag = hashlib.sha1(ep.key.encode()).hexdigest()[:8]
    return f"{cfg.content_dir}/{ep.date}-{slug}.md", f"devocional/{ep.date}-{tag}"


def summarize_with_fallback(text: str, title: str, cfg: Settings, secrets: Secrets) -> dict:
    """Key points from llm_model, falling back to llm_fallback_models while the LLM is unavailable."""
    models = [cfg.llm_model, *[m for m in cfg.llm_fallback_models if m and m != cfg.llm_model]]
    for i, model in enumerate(models):
        try:
            summary = ai.summarize_full(
                text, title, cfg.llm_base_url, model, secrets.llm_api_key, cfg.min_points, cfg.max_points
            )
            if i:
                log.info("Summary made with fallback model %s", model)
            return summary
        except ai.LLMUnavailable as exc:
            log.warning("Model %s unavailable: %s", model, str(exc)[:120])
            if i == len(models) - 1:
                raise
    raise AssertionError("unreachable")


def cached_transcription(ep: Episode, cfg: Settings, inbox, workdir: Path | None) -> dict:
    """Transcribe the episode, reusing an earlier transcript (e.g. when the LLM failed in a previous run)."""
    cache_dir = Path(workdir or tempfile.gettempdir()) / "devocionales-transcripts"
    cache = cache_dir / f"{hashlib.sha1(ep.key.encode()).hexdigest()}.json"
    if cache.exists():
        log.info("Reusing the transcript from a previous run")
        return json.loads(cache.read_text())
    with tempfile.TemporaryDirectory(dir=workdir) as tmp:
        audio = sources.download(
            ep.audio_url, Path(tmp) / "audio", cfg.max_audio_mb << 20, session=inbox.http if inbox else None
        )
        transcription = ai.transcribe(audio, cfg.transcriber_url, cfg.language)
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps(transcription, ensure_ascii=False))
    return transcription


def process(ep: Episode, cfg: Settings, secrets: Secrets, workdir: Path | None = None) -> dict:
    """Download, transcribe, summarize and open the PR for one episode. Returns its registry entry.

    Raises ai.LLMUnavailable (before opening any PR) when the LLM is rate limited or down, so the
    episode is retried in a later run instead of being published without its key points.
    """
    if not secrets.github_token:
        raise RuntimeError("Variable devocionales_github_token is not set: cannot open the PR")
    inbox = sources.Inbox(cfg.inbox_url, secrets.inbox_token) if ep.source == "inbox" else None
    if inbox:
        inbox.report(ep.inbox_id, "procesando")

    transcription = cached_transcription(ep, cfg, inbox, workdir)
    text = transcription.get("text", "")
    log.info("Transcript: %d words, %.0f s of audio", len(text.split()), transcription.get("duration") or 0)

    problems = ai.check_transcript(text, cfg.min_transcript_words)
    points: list[str] = []
    meta: dict = {"books": [], "topics": []}
    if not problems:
        if secrets.llm_api_key:
            try:
                summary = summarize_with_fallback(text, ep.title, cfg, secrets)
                points, meta = summary["points"], summary
                problems += ai.check_summary(points, text, cfg.min_points, cfg.max_points, cfg.min_point_support)
            except ai.LLMUnavailable:
                if inbox:
                    inbox.report(ep.inbox_id, "pendiente", nota="Resumen pospuesto: el LLM no responde ahora")
                raise
            except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                problems.append(f"no se pudo generar el resumen ({type(exc).__name__})")
                log.warning("Summary failed: %s", exc)
        else:
            problems.append("sin resumen: falta la Variable devocionales_gemini_api_key")

    path, branch = article_path(cfg, ep)
    gh = publish.GitHub(secrets.github_token, cfg.github_repo, api=cfg.github_api)
    pr = gh.open_pr(
        branch,
        cfg.github_base,
        path,
        publish.render_markdown(
            ep, points, transcription, books=meta["books"], topics=meta["topics"], suffix=cfg.title_suffix_pattern
        ),
        publish.display_title(ep.title, cfg.title_suffix_pattern),
        publish.pr_body(ep, transcription, problems),
    )
    if problems or not cfg.auto_merge:
        status = "review"
        log.warning("PR %s left open for review: %s", pr["html_url"], "; ".join(problems) or "auto_merge is off")
    else:
        status = gh.enable_auto_merge(pr)
        log.info("PR %s: %s", pr["html_url"], status)

    if inbox:
        inbox.report(ep.inbox_id, "publicado" if status != "review" else "revisar", pr["html_url"], "; ".join(problems))
    return {
        "status": status,
        "pr": pr["html_url"],
        "title": ep.title,
        "date": ep.date,
        "problems": problems,
        "metadata_version": cfg.metadata_version,
        "at": datetime.now(UTC).isoformat(timespec="seconds"),
    }


def report_failure(ep: Episode, cfg: Settings, secrets: Secrets, error: str) -> None:
    """Tell the inbox that this upload failed, so the admin page shows it."""
    if ep.source != "inbox" or not secrets.inbox_token:
        return
    try:
        sources.Inbox(cfg.inbox_url, secrets.inbox_token).report(ep.inbox_id, "error", nota=error[:300])
    except Exception:
        log.exception("Could not report the failure to the inbox")
