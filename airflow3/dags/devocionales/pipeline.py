"""Steps of the devotionals pipeline, free of Airflow so they can be tested on their own.

The DAG (devocionales_pipeline.py) only wires these functions to Airflow Variables and tasks.
"""

from __future__ import annotations

import hashlib
import json
import logging
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

from devocionales import ai, publish, sources
from devocionales.config import Secrets, Settings
from devocionales.sources import Episode

log = logging.getLogger(__name__)


def discover(cfg: Settings, secrets: Secrets, processed: dict, first: set[str] | None = None) -> list[Episode]:
    """New episodes from the RSS feed and the inbox that are not in the processed registry.

    Keys in `first` (regenerate requests from the admin) go before everything else."""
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
    new.sort(key=lambda e: e.key not in (first or set()))  # stable: the rest keep their order
    log.info("Found %d episodes, %d new; processing up to %d", len(found), len(new), cfg.max_episodes_per_run)
    return new[: cfg.max_episodes_per_run]


def article_path(cfg: Settings, ep: Episode) -> tuple[str, str]:
    """(file path in the web repo, branch name). Stable for a given episode, so reruns reuse them."""
    slug = publish.slugify(publish.display_title(ep.title, cfg.title_suffix_pattern))
    tag = hashlib.sha1(ep.key.encode()).hexdigest()[:8]
    return f"{cfg.content_dir}/{ep.date}-{slug}.md", f"devocional/{ep.date}-{tag}"


class LLM:
    """Calls to llm_model with fallback to llm_fallback_models while a model is unavailable (503/429/404).

    Once a model fails, the next calls of the same episode go straight to the one that answered.
    """

    def __init__(self, cfg: Settings, secrets: Secrets, models: list[str] | None = None):
        self.cfg, self.key = cfg, secrets.llm_api_key
        chain = list(dict.fromkeys(m for m in (models or [cfg.llm_model, *cfg.llm_fallback_models]) if m))
        out = exhausted_models()
        # Models out of daily quota are skipped until it resets, so hourly runs do not hit them again.
        self.models = [m for m in chain if m not in out] or chain[-1:]
        if len(self.models) < len(chain):
            log.info("Skipping models out of daily quota: %s", ", ".join(m for m in chain if m in out))
        self.i = 0
        self.calls = 0

    def __call__(self, fn, *args, **kw):
        if self.calls and self.cfg.llm_pause_s:
            time.sleep(self.cfg.llm_pause_s)  # free tier: a few requests per minute
        self.calls += 1
        while True:
            model = self.models[self.i]
            if "gemma" in model and self.calls > 1 and self.cfg.llm_pause_gemma_s > self.cfg.llm_pause_s:
                time.sleep(self.cfg.llm_pause_gemma_s - self.cfg.llm_pause_s)  # 16K tokens/minute
            try:
                out = fn(*args, base_url=self.cfg.llm_base_url, model=model, api_key=self.key, **kw)
                if self.i:
                    log.info("%s made with fallback model %s", fn.__name__, model)
                return out
            except ai.LLMUnavailable as exc:
                log.warning("Model %s unavailable: %s", model, str(exc)[:120])
                if exc.daily_quota:
                    mark_exhausted(model)
                if self.i == len(self.models) - 1:
                    raise
                self.i += 1


PACIFIC = ZoneInfo("America/Los_Angeles")  # the Gemini daily quota resets at midnight Pacific time


def _exhausted_file() -> Path:
    return Path(tempfile.gettempdir()) / "devocionales-llm-exhausted.json"


def exhausted_models(now: datetime | None = None) -> set[str]:
    """Models whose daily quota ran out and has not reset yet."""
    now = now or datetime.now(UTC)
    try:
        data = json.loads(_exhausted_file().read_text())
    except (OSError, ValueError):
        return set()
    return {m for m, until in data.items() if datetime.fromisoformat(until) > now}


def mark_exhausted(model: str, now: datetime | None = None) -> None:
    now = now or datetime.now(UTC)
    local = now.astimezone(PACIFIC)
    reset = datetime.combine(local.date() + timedelta(days=1), datetime.min.time(), PACIFIC)
    f = _exhausted_file()
    try:
        data = json.loads(f.read_text())
    except (OSError, ValueError):
        data = {}
    data = {m: u for m, u in data.items() if datetime.fromisoformat(u) > now}
    data[model] = reset.astimezone(UTC).isoformat(timespec="seconds")
    f.write_text(json.dumps(data))
    log.warning("Model %s is out of daily quota until %s", model, data[model])


def summarize_with_fallback(text: str, title: str, cfg: Settings, secrets: Secrets) -> dict:
    """Key points from llm_model, falling back to llm_fallback_models while the LLM is unavailable."""
    return LLM(cfg, secrets)(ai.summarize_full, text, title, n_min=cfg.min_points, n_max=cfg.max_points)


def article_id(cfg: Settings, key: str, title: str, date: str) -> str:
    """Id of the article in the web (file name without .md), as the admin and the control API use it."""
    path, _ = article_path(cfg, Episode(key=key, source=key.split(":")[0], title=title, date=date, audio_url=""))
    return Path(path).stem


def web_control(cfg: Settings, secrets: Secrets) -> dict | None:
    """{"ocultos": {id}, "eliminados": {id: iso datetime}, "sin_imagen": [{id, titulo, puntos}]} from the web
    admin (published devotionals without image, newest first), or None if unreachable."""
    if not (cfg.control_url and secrets.inbox_token):
        return None
    try:
        r = requests.get(cfg.control_url, headers={"Authorization": f"Bearer {secrets.inbox_token}"}, timeout=30)
        r.raise_for_status()
        data = r.json()
        return {
            "ocultos": set(data.get("ocultos") or []),
            "eliminados": dict(data.get("eliminados") or {}),
            "regenerar": dict(data.get("regenerar") or {}),
            "imagen_estilo": dict(data.get("imagen_estilo") or {}),
            "ajustes": dict(data.get("ajustes") or {}),
            # None (not []) when the web does not send the image queue (older web): the images DAG must fail
            # instead of thinking there is nothing to draw.
            "sin_imagen": list(data["sin_imagen"]) if isinstance(data.get("sin_imagen"), list) else None,
        }
    except Exception:
        log.exception("Could not read hidden/deleted devotionals from the web")
        return None


# Settings that the «Zona técnica» of the web admin may change, with their allowed range.
TUNABLE: dict[str, tuple[type, float, float]] = {
    "images_per_run": (int, 0, 5),
    "images_per_day": (int, 0, 100),
    "points_overlap_min": (float, 0.5, 0.95),
}


def apply_web_settings(cfg: Settings, control: dict | None) -> Settings:
    """Overrides from the web admin on top of devocionales_config, only the TUNABLE keys and in range."""
    for key, value in ((control or {}).get("ajustes") or {}).items():
        if key not in TUNABLE:
            continue
        kind, low, high = TUNABLE[key]
        try:
            v = kind(value)
        except (TypeError, ValueError):
            continue
        if low <= v <= high and getattr(cfg, key) != v:
            log.info("Setting from the web admin: %s = %s", key, v)
            setattr(cfg, key, v)
    return cfg


def report_status(cfg: Settings, secrets: Secrets, section: str, data: dict) -> None:
    """Send what the «Zona técnica» of the web admin shows (no secrets). Never fails the task."""
    if not (cfg.control_url and secrets.inbox_token):
        return
    url = cfg.control_url.rsplit("/", 1)[0] + "/estado"
    body = {"seccion": section, "datos": {**data, "at": datetime.now(UTC).replace(microsecond=0).isoformat()}}
    try:
        r = requests.post(url, json=body, headers={"Authorization": f"Bearer {secrets.inbox_token}"}, timeout=30)
        r.raise_for_status()
    except Exception as exc:
        log.warning("Could not send the status to the web admin: %s", str(exc)[:200])


def exhausted_until(now: datetime | None = None) -> dict[str, str]:
    """{model: ISO time} of the Gemini models out of daily quota, for the admin."""
    now = now or datetime.now(UTC)
    try:
        data = json.loads(_exhausted_file().read_text())
    except (OSError, ValueError):
        return {}
    return {m: until for m, until in data.items() if datetime.fromisoformat(until) > now}


def _cache_file(key: str, workdir: Path | None = None) -> Path:
    return (
        Path(workdir or tempfile.gettempdir())
        / "devocionales-transcripts"
        / f"{hashlib.sha1(key.encode()).hexdigest()}.json"
    )


def forget_transcript(key: str) -> None:
    """A deleted devotional is transcribed again from the audio."""
    _cache_file(key).unlink(missing_ok=True)


def cached_transcription(ep: Episode, cfg: Settings, inbox, workdir: Path | None) -> dict:
    """Transcribe the episode, reusing an earlier transcript (e.g. when the LLM failed in a previous run)."""
    cache = _cache_file(ep.key, workdir)
    cache_dir = cache.parent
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


def batching(cfg: Settings, now: datetime | None = None) -> bool:
    """True while devotionals and images go out in batches (Settings.batch_every_days / batch_until)."""
    now = now or datetime.now(UTC)
    return cfg.batch_every_days > 0 and (not cfg.batch_until or now.date().isoformat() < cfg.batch_until)


def batch_due(cfg: Settings, last: str, now: datetime | None = None) -> bool:
    """True when a new batch may go out: batching is off, there was none yet, or the last one is old enough."""
    now = now or datetime.now(UTC)
    if not batching(cfg, now) or not last:
        return True
    return now - datetime.fromisoformat(last) >= timedelta(days=cfg.batch_every_days)


def process(ep: Episode, cfg: Settings, secrets: Secrets, workdir: Path | None = None, batch: str = "") -> dict:
    """Download, transcribe, summarize and open the PR for one episode. Returns its registry entry.

    With `batch` (a branch name) the article is only committed to that branch: publish_batch opens the one PR
    of the batch at the end of the run.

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
    changes: list[str] = []
    review = ""
    if not problems:
        if secrets.llm_api_key:
            llm = LLM(cfg, secrets)
            fix_llm = LLM(cfg, secrets, cfg.llm_correct_models) if cfg.llm_correct_models else llm
            try:
                # 1. Fix misheard words only (guarded in ai.correction_ok); 2. summary; 3. self-review.
                if cfg.correct_transcript:
                    try:
                        text, changes = fix_llm(ai.correct_transcript, text, ep.title)
                    except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                        log.warning("Transcript correction failed, keeping the Whisper text: %s", exc)
                meta = llm(ai.summarize_full, text, ep.title, n_min=cfg.min_points, n_max=cfg.max_points)
                if cfg.review_summary:
                    try:
                        meta, review = llm(
                            ai.review_summary, meta, text, ep.title, n_min=cfg.min_points, n_max=cfg.max_points
                        )
                    except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                        log.warning("Summary review failed, keeping the summary: %s", exc)
                points = meta["points"]
                if weak := ai.weak_points(points, text, cfg.points_overlap_min):
                    rewritten = list(points)
                    try:  # one rewrite of the weak points with the preacher's own words
                        fixed = llm(ai.fix_points, [points[i] for i in weak], text)
                        for i, p in zip(weak, fixed, strict=True):
                            rewritten[i] = p  # "" = the LLM says it is not in the transcript
                    except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                        log.warning("Rewrite of weak points failed: %s", exc)
                    kept = [p for p in rewritten if p and not ai.weak_points([p], text, cfg.points_overlap_min)]
                    log.info("Weak points: %d, kept %d of %d points", len(weak), len(kept), len(points))
                    # Too few good points left: keep the originals and leave the PR for review.
                    if len(kept) >= cfg.min_points_kept:
                        points = kept
                problems += ai.check_summary(
                    points, text, min(cfg.min_points, cfg.min_points_kept), cfg.max_points, cfg.points_overlap_min
                )
            except ai.LLMUnavailable:
                if inbox:
                    inbox.report(ep.inbox_id, "pendiente", nota="Resumen pospuesto: el LLM no responde ahora")
                raise
            except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                problems.append(f"no se pudo generar el resumen ({type(exc).__name__})")
                log.warning("Summary failed: %s", exc)
        else:
            problems.append("sin resumen: falta la Variable devocionales_gemini_api_key")

    now = datetime.now(UTC).isoformat(timespec="seconds")
    path, branch = article_path(cfg, ep)
    gh = publish.GitHub(secrets.github_token, cfg.github_repo, api=cfg.github_api)
    markdown = publish.render_markdown(
        ep,
        points,
        transcription,
        books=meta["books"],
        topics=meta["topics"],
        suffix=cfg.title_suffix_pattern,
        text=text,
        generated=now,
        summary=meta.get("summary", ""),
    )
    title = publish.display_title(ep.title, cfg.title_suffix_pattern)
    body = publish.pr_body(ep, transcription, problems, changes=changes, review=review)
    if batch:
        gh.write_file(batch, cfg.github_base, path, markdown, f"Devocional: {title}", reset=False)
        log.info("%s committed to the batch %s", path, batch)
        if inbox:
            inbox.report(ep.inbox_id, "procesando", nota="Listo: se publica con el próximo lote de devocionales")
        return {
            "status": "lote",
            "batch": batch,
            "body": body,
            "pr": "",
            "title": ep.title,
            "date": ep.date,
            "problems": problems,
            "metadata_version": cfg.metadata_version,
            "id": Path(path).stem,
            "at": now,
            "inbox_id": ep.inbox_id if inbox else "",
        }
    pr = gh.open_pr(branch, cfg.github_base, path, markdown, title, body)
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
        "id": Path(path).stem,
        "at": now,
    }


def publish_batch(cfg: Settings, secrets: Secrets, batch: str, entries: list[dict]) -> tuple[dict, str]:
    """Open the one PR of a batch of devotionals (already committed to `batch`) and merge it automatically
    unless one of them needs review. Tells the web inbox about the uploaded ones. Returns (pr, status)."""
    gh = publish.GitHub(secrets.github_token, cfg.github_repo, api=cfg.github_api)
    problems = [f"{e.get('title', '')}: {p}" for e in entries for p in e.get("problems") or []]
    n = len(entries)
    title = f"Devocionales: {n} nuevo{'s' if n > 1 else ''}" if n > 1 else f"Devocional: {entries[0].get('title', '')}"
    body = "\n\n---\n\n".join(
        [f"Lote de {n} devocional{'es' if n > 1 else ''} (un solo PR para gastar menos minutos de GitHub Actions)."]
        + [e.get("body", "") for e in entries]
    )
    pr = gh.open_or_update_pr(batch, cfg.github_base, title, body)
    if problems or not cfg.auto_merge:
        status = "review"
        log.warning("Batch PR %s left open for review: %s", pr["html_url"], "; ".join(problems) or "auto_merge is off")
    else:
        status = gh.enable_auto_merge(pr)
        log.info("Batch PR %s: %s", pr["html_url"], status)
    if secrets.inbox_token:
        inbox = sources.Inbox(cfg.inbox_url, secrets.inbox_token)
        for e in entries:
            if e.get("inbox_id"):
                bad = "; ".join(e.get("problems") or [])
                inbox.report(e["inbox_id"], "revisar" if status == "review" else "publicado", pr["html_url"], bad)
    return pr, status


def report_failure(ep: Episode, cfg: Settings, secrets: Secrets, error: str) -> None:
    """Tell the inbox that this upload failed, so the admin page shows it."""
    if ep.source != "inbox" or not secrets.inbox_token:
        return
    try:
        sources.Inbox(cfg.inbox_url, secrets.inbox_token).report(ep.inbox_id, "error", nota=error[:300])
    except Exception:
        log.exception("Could not report the failure to the inbox")


def sample_images(cfg: Settings, secrets: Secrets, models: list[str], fallback: dict | None = None) -> dict:
    """Draw the newest devotional without image once per model, without publishing anything (to compare
    models). Returns {"id", "alt", "scene", "images": {model: base64 WebP 1080x1350 or error}}."""
    import base64

    from devocionales import imagenes

    control = web_control(cfg, secrets)
    queue = (control or {}).get("sin_imagen") or ([fallback] if fallback else [])
    if not queue:
        return {}
    d = queue[0]
    sc = LLM(cfg, secrets)(imagenes.scene, d.get("titulo", ""), d.get("puntos") or [])
    out = {"id": d["id"], "alt": sc["alt"], "scene": sc["scene"], "images": {}}
    for model in models:
        try:
            raw = imagenes.draw(
                imagenes.STYLE + sc["scene"], cfg.cf_account_id, secrets.cf_ai_token, model, cfg.image_steps, cfg.cf_api
            )
            out["images"][model] = base64.b64encode(imagenes.to_webp(raw)[0]).decode()
            log.info("Sample with %s: %d KB", model, len(raw) // 1024)
        except Exception as exc:
            out["images"][model] = f"error: {str(exc)[:300]}"
            log.warning("Sample with %s failed: %s", model, exc)
    return out


def _neurons_for(model: str, budget: dict) -> float:
    from devocionales import estilos

    return float(budget.get("per_model", {}).get(model) or estilos.MODELS.get(model, {}).get("neurons") or 1000)


def illustrate(cfg: Settings, secrets: Secrets, limit: int, budget: dict | None = None) -> tuple[list[dict], bool]:
    """Draw up to `limit` images for published devotionals without one (regenerate requests first, then
    newest first) and publish them in one PR, touching only the image fields of each article.

    `budget` ({"neurons": used today, "per_model": {model: neurons per image}}) is updated in place: it stops
    when the next image would go over the free daily neurons. Style and model come from the web admin
    (control API), per devotional if a regeneration asked for one. Returns ([{id, image, alt}], out_for_today).
    """
    from devocionales import estilos, imagenes

    budget = budget if budget is not None else {}
    budget.setdefault("neurons", 0.0)
    budget.setdefault("per_model", {})
    if limit <= 0:
        return [], False
    control = web_control(cfg, secrets)
    if control is None:
        raise RuntimeError("Web control API unreachable (see the log above): no images this run")
    if control["sin_imagen"] is None:
        raise RuntimeError("The web control API sends no image queue (sin_imagen): is the web up to date?")
    queue = [d for d in control["sin_imagen"] if d.get("id") not in control["ocultos"]][:limit]
    log.info("%d devotionals without image; drawing %d", len(control["sin_imagen"]), len(queue))
    if not queue:
        return [], False
    chosen = control.get("imagen_estilo") or {}
    gh = publish.GitHub(secrets.github_token, cfg.github_repo, api=cfg.github_api)
    llm = LLM(cfg, secrets)
    files: dict[str, bytes] = {}
    done: list[dict] = []
    out = False
    for d in queue:
        aid = d["id"]
        style = estilos.pick([d.get("estilo"), chosen.get("dibujo")], estilos.STYLES, cfg.image_style)
        model = estilos.pick([d.get("modelo"), chosen.get("modelo")], estilos.MODELS, cfg.image_model)
        need = _neurons_for(model, budget)
        if budget["neurons"] + need > cfg.image_daily_neurons:
            log.info(
                "Next image needs ~%.0f neurons and %.0f of %d are used: done for today",
                need,
                budget["neurons"],
                cfg.image_daily_neurons,
            )
            out = True
            break
        try:
            wish = d.get("descripcion") or chosen.get("descripcion") or ""
            sc = llm(imagenes.scene, d.get("titulo", ""), d.get("puntos") or [], wish=wish)
            raw, used = imagenes.draw_measured(
                estilos.style_prompt(style) + sc["scene"],
                cfg.cf_account_id,
                secrets.cf_ai_token,
                model,
                cfg.image_steps,
                cfg.cf_api,
            )
        except (ai.LLMUnavailable, imagenes.ImageUnavailable) as exc:
            out = getattr(exc, "quota", False)
            log.warning("Stopping at %s%s: %s", aid, " for today" if out else "", str(exc)[:200])
            break
        if used:
            budget["per_model"][model] = round(used, 1)
        budget["neurons"] = round(budget["neurons"] + (used or need), 1)
        main, thumb = imagenes.to_webp(raw)
        tag, at = imagenes.stamp()
        img, mini = f"{imagenes.IMG_DIR}/{aid}.{tag}.webp", f"{imagenes.IMG_DIR}/{aid}.{tag}.thumb.webp"
        md_path = f"{cfg.content_dir}/{aid}.md"
        md = imagenes.with_image(
            gh.read_file(md_path, cfg.github_base),
            {
                "image": "/" + img.removeprefix("public/"),
                "image_thumb": "/" + mini.removeprefix("public/"),
                "image_alt": sc["alt"],
                "image_at": at,
            },
        )
        files.update({img: main, mini: thumb, md_path: md.encode()})
        done.append({"id": aid, "image": img, "alt": sc["alt"], "scene": sc["scene"], "style": style, "model": model})
        log.info(
            "Image for %s (%s, %s, %s neurons): %s (%d KB)",
            aid,
            style,
            model,
            used or f"~{need:.0f}",
            sc["alt"],
            len(main) // 1024,
        )
    if not done:
        return [], out
    title = f"Devocionales: {len(done)} ilustración{'es' if len(done) > 1 else ''}"
    body = "\n".join(
        ["Ilustraciones generadas con Cloudflare Workers AI, 4:5 en WebP:", ""]
        + [f"- `{x['id']}` ({x['style']}, `{x['model']}`): {publish.md_text(x['alt'])}" for x in done]
        + ["", "_PR abierto por el DAG `devocionales_imagenes` de airflow3._"]
    )
    pr = gh.open_pr_files(f"imagenes/{imagenes.stamp()[0]}", cfg.github_base, files, title, body)
    if cfg.auto_merge:
        status = gh.enable_auto_merge(pr)
        log.info("Images PR %s: %s", pr.get("html_url"), status)
    else:
        log.info("Images PR: %s", pr.get("html_url"))
    return done, out


SAMPLE_SCENE = (
    "A shepherd walking with his sheep along a path on a green hillside at sunrise, a small village in the distance."
)
SAMPLES_DIR = "public/devocionales/estilos"
CATALOG_PATH = "src/lib/estilos-imagen.json"


def style_samples(cfg: Settings, secrets: Secrets, budget: dict) -> dict:
    """One sample per drawing style (default model) and per model (default style), all of the same scene,
    plus the catalogue with the neurons measured per model, published to the web repo for the admin."""
    import json as _json

    from devocionales import estilos, imagenes

    budget.setdefault("neurons", 0.0)
    budget.setdefault("per_model", {})
    jobs = [("dibujo", k, k, cfg.image_model) for k in estilos.STYLES]
    jobs += [("modelo", estilos.slug(m), cfg.image_style, m) for m in estilos.MODELS]
    files: dict[str, bytes] = {}
    made: dict[str, str] = {}
    for kind, key, style, model in jobs:
        need = _neurons_for(model, budget)
        if budget["neurons"] + need > cfg.image_daily_neurons:
            log.warning("No neurons left today for the sample %s-%s", kind, key)
            continue
        try:
            raw, used = imagenes.draw_measured(
                estilos.style_prompt(style) + SAMPLE_SCENE,
                cfg.cf_account_id,
                secrets.cf_ai_token,
                model,
                cfg.image_steps,
                cfg.cf_api,
            )
        except Exception as exc:
            log.warning("Sample %s-%s failed: %s", kind, key, str(exc)[:200])
            continue
        if used:
            budget["per_model"][model] = round(used, 1)
        budget["neurons"] = round(budget["neurons"] + (used or need), 1)
        path = f"{SAMPLES_DIR}/{kind}-{key}.webp"
        files[path] = imagenes.to_webp(raw)[1]  # thumbnail 240x300 is enough for the admin
        made[f"{kind}-{key}"] = "/" + path.removeprefix("public/")
        log.info("Sample %s-%s with %s: %s neurons", kind, key, model, used)
    per = budget["per_model"]
    catalog = {
        "defecto": {"dibujo": cfg.image_style, "modelo": cfg.image_model},
        "neuronas_al_dia": cfg.image_daily_neurons,
        "dibujos": [
            {"clave": k, "nombre": v["nombre"], "muestra": made.get(f"dibujo-{k}", "")}
            for k, v in estilos.STYLES.items()
        ],
        "modelos": [
            {
                "id": m,
                "nombre": v["nombre"],
                "neuronas": per.get(m) or v["neurons"],
                "medido": m in per or bool(v.get("measured")),
                "al_dia": int(cfg.image_daily_neurons // (per.get(m) or v["neurons"])),
                "muestra": made.get(f"modelo-{estilos.slug(m)}", ""),
            }
            for m, v in estilos.MODELS.items()
        ],
    }
    files[CATALOG_PATH] = (_json.dumps(catalog, ensure_ascii=False, indent=2) + "\n").encode()
    gh = publish.GitHub(secrets.github_token, cfg.github_repo, api=cfg.github_api)
    body = "Muestras de los estilos y modelos de imagen para el admin, y las neuronas medidas de cada modelo."
    pr = gh.open_pr_files(f"estilos/{imagenes.stamp()[0]}", cfg.github_base, files, "Estilos de imagen: muestras", body)
    if cfg.auto_merge:
        gh.enable_auto_merge(pr)
    log.info("Samples PR: %s", pr.get("html_url"))
    return catalog
