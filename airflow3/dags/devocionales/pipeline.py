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

import requests

from ai_router.core import Result, Router, Unavailable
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


class Chat:
    """JSON answers from a text alias of the AI router, with a pause between calls (free tier: few a minute)."""

    def __init__(self, router: Router, alias: str, pause: float = 0):
        self.router, self.alias, self.pause = router, alias, pause
        self.calls = 0

    def __call__(self, prompt: str, temperature: float = 0.2):
        if self.calls and self.pause:
            time.sleep(self.pause)
        self.calls += 1
        params = {"system": ai.SYSTEM_PROMPT, "json_mode": True, "temperature": temperature}
        return self.router.run(self.alias, prompt, **params).json()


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
            # Published devotionals whose audio has no AAC copy on the web yet: [{id, audio}], newest first.
            "sin_audio": list(data.get("sin_audio") or []),
        }
    except Exception:
        log.exception("Could not read hidden/deleted devotionals from the web")
        return None


def convert_audios(cfg: Settings, secrets: Secrets, limit: int) -> list[dict]:
    """Turn the audio of up to `limit` published devotionals into AAC with the transcriber (/convert) and upload
    it to the web, which then serves that copy instead of the ALAC of the RSS. Returns [{id, kb}] of the done ones;
    one that fails is logged and left for the next run."""
    control = web_control(cfg, secrets)
    if control is None or limit <= 0:
        return []
    queue = control["sin_audio"][:limit]
    log.info("%d devotionals without AAC audio; converting %d", len(control["sin_audio"]), len(queue))
    done = []
    for d in queue:
        aid, url = d.get("id", ""), d.get("audio", "")
        if not (aid and url.startswith(("https://", "http://"))):
            continue
        try:
            with tempfile.TemporaryDirectory() as tmp:
                src = sources.download(url, Path(tmp) / "audio", cfg.max_audio_mb << 20)
                with src.open("rb") as f:
                    r = requests.post(
                        f"{cfg.transcriber_url}/convert",
                        params={"bitrate": cfg.audio_bitrate},
                        data=f,
                        headers={"Content-Length": str(src.stat().st_size)},
                        timeout=600,
                    )
                r.raise_for_status()
            up = requests.post(
                f"{cfg.audio_upload_url}/{aid}",
                data=r.content,
                headers={"Authorization": f"Bearer {secrets.inbox_token}", "Content-Type": "audio/mp4"},
                timeout=120,
            )
            up.raise_for_status()
        except (requests.RequestException, ValueError) as exc:
            log.warning("AAC audio of %s not done (next run will try again): %s", aid, str(exc)[:200])
            continue
        done.append({"id": aid, "kb": len(r.content) // 1024})
        log.info("AAC audio of %s uploaded (%d KB)", aid, len(r.content) // 1024)
    return done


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


def _cache_file(key: str, workdir: Path | None = None) -> Path:
    return (
        Path(workdir or tempfile.gettempdir())
        / "devocionales-transcripts"
        / f"{hashlib.sha1(key.encode(), usedforsecurity=False).hexdigest()}.json"  # only a file name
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


def process(
    ep: Episode, cfg: Settings, secrets: Secrets, router: Router, workdir: Path | None = None, batch: str = ""
) -> dict:
    """Download, transcribe, summarize and open the PR for one episode. Returns its registry entry.

    With `batch` (a branch name) the article is only committed to that branch: publish_batch opens the one PR
    of the batch at the end of the run.

    Raises Unavailable (before opening any PR) when no text model can answer now, so the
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
            chat = Chat(router, "text-summary", cfg.llm_pause_s)
            fix_chat = Chat(router, "text-correction", cfg.llm_pause_s)
            try:
                # 1. Fix misheard words only (guarded in ai.correction_ok); 2. summary; 3. self-review.
                if cfg.correct_transcript:
                    try:
                        text, changes = ai.correct_transcript(text, ep.title, fix_chat)
                    except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                        log.warning("Transcript correction failed, keeping the Whisper text: %s", exc)
                meta = ai.summarize_full(text, ep.title, chat, n_min=cfg.min_points, n_max=cfg.max_points)
                if cfg.review_summary:
                    try:
                        meta, review = ai.review_summary(
                            meta, text, ep.title, chat, n_min=cfg.min_points, n_max=cfg.max_points
                        )
                    except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                        log.warning("Summary review failed, keeping the summary: %s", exc)
                points = meta["points"]
                if weak := ai.weak_points(points, text, cfg.points_overlap_min):
                    rewritten = list(points)
                    try:  # one rewrite of the weak points with the preacher's own words
                        fixed = ai.fix_points([points[i] for i in weak], text, chat)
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
            except Unavailable:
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


def sample_images(
    cfg: Settings, secrets: Secrets, router: Router, models: list[str], fallback: dict | None = None
) -> dict:
    """Draw the newest devotional without image once per model, without publishing anything (to compare
    models). Returns {"id", "alt", "scene", "images": {model: base64 WebP 1080x1350 or error}}."""
    import base64

    from devocionales import imagenes

    control = web_control(cfg, secrets)
    queue = (control or {}).get("sin_imagen") or ([fallback] if fallback else [])
    if not queue:
        return {}
    d = queue[0]
    sc = imagenes.scene(d.get("titulo", ""), d.get("puntos") or [], Chat(router, "text-summary"))
    out = {"id": d["id"], "alt": sc["alt"], "scene": sc["scene"], "images": {}}
    for model in models:
        try:
            raw = router.run("image-comic", imagenes.STYLE + sc["scene"], route=f"{IMAGES}/{model}").image
            out["images"][model] = base64.b64encode(imagenes.to_webp(raw)[0]).decode()
            log.info("Sample with %s: %d KB", model, len(raw) // 1024)
        except Exception as exc:
            out["images"][model] = f"error: {str(exc)[:300]}"
            log.warning("Sample with %s failed: %s", model, exc)
    return out


IMAGES_BRANCH = "imagenes/"  # prefix of the branches of the images PRs
IMAGES = "cloudflare"  # provider in ai_router_config of the models that the web admin offers


def neurons_a_day(router: Router) -> float:
    return (router.cfg["providers"].get(IMAGES) or {}).get("units_per_day") or 0


def _spend(budget: dict, out: Result) -> None:
    """Add an image to {"neurons": used today, "per_model": {model: neurons per image}}, shown in the admin."""
    if out.route.startswith(f"{IMAGES}/"):
        budget["neurons"] = round(budget["neurons"] + out.units, 1)
        if out.measured:
            budget["per_model"][out.model] = round(out.units, 1)


def illustrate(
    cfg: Settings,
    secrets: Secrets,
    router: Router,
    limit: int,
    budget: dict | None = None,
    deadline: float | None = None,
) -> tuple[list[dict], bool]:
    """Draw up to `limit` images for published devotionals without one (regenerate requests first, then
    newest first) and publish them in one PR, touching only the image fields of each article.

    The router stops the images when the next one would go over the free daily allowance; `budget` (see _spend)
    is updated in place. The drawing style comes from the web admin (control API), per devotional if a
    regeneration asked for one. So does the model; if nobody chose one, the alias image-comic decides.
    Returns ([{id, image, alt}], out_for_today).
    Past `deadline` (time.monotonic()) no new image is started: the PR goes out with what is drawn, so the task
    ends well before its execution_timeout and nothing is lost; the rest waits for the next run.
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
    gh = publish.GitHub(secrets.github_token, cfg.github_repo, api=cfg.github_api)
    # The web only learns about an image once its PR is deployed: skip those still waiting in an open PR,
    # or every run until then would draw them again.
    pending = gh.pending_ids(cfg.github_base, IMAGES_BRANCH, cfg.content_dir)
    queue = [d for d in control["sin_imagen"] if d.get("id") not in control["ocultos"] and d.get("id") not in pending]
    queue = queue[:limit]
    log.info(
        "%d devotionals without image (%d already in an open images PR); drawing %d",
        len(control["sin_imagen"]),
        len(pending),
        len(queue),
    )
    if not queue:
        return [], False
    chosen = control.get("imagen_estilo") or {}
    chat = Chat(router, "text-summary", cfg.llm_pause_s)
    files: dict[str, bytes] = {}
    done: list[dict] = []
    out = False
    for d in queue:
        aid = d["id"]
        if deadline is not None and time.monotonic() >= deadline:
            log.warning(
                "Time budget of this run used up after %d images: publishing them, the rest next run", len(done)
            )
            break
        style = estilos.pick([d.get("estilo"), chosen.get("dibujo")], estilos.STYLES, cfg.image_style)
        chosen_model = estilos.pick([d.get("modelo"), chosen.get("modelo")], estilos.MODELS, "")
        drawing = False
        try:
            wish = d.get("descripcion") or chosen.get("descripcion") or ""
            sc = imagenes.scene(d.get("titulo", ""), d.get("puntos") or [], chat, wish=wish)
            drawing = True
            drawn = router.run(
                "image-comic",
                estilos.style_prompt(style) + sc["scene"],
                route=f"{IMAGES}/{chosen_model}" if chosen_model else "",
            )
        except Unavailable as exc:
            out = drawing and exc.daily
            log.warning("Stopping at %s%s: %s", aid, " for today" if out else "", str(exc)[:200])
            break
        _spend(budget, drawn)
        model = drawn.model
        main, thumb = imagenes.to_webp(drawn.image)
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
            drawn.units if drawn.measured else f"~{drawn.units:.0f}",
            sc["alt"],
            len(main) // 1024,
        )
    if not done:
        return [], out
    title = f"Devocionales: {len(done)} ilustración{'es' if len(done) > 1 else ''}"
    body = "\n".join(
        ["Ilustraciones generadas con IA, 4:5 en WebP:", ""]
        + [f"- `{x['id']}` ({x['style']}, `{x['model']}`): {publish.md_text(x['alt'])}" for x in done]
        + ["", "_PR abierto por el DAG `devocionales_imagenes` de airflow3._"]
    )
    pr = gh.open_pr_files(f"{IMAGES_BRANCH}{imagenes.stamp()[0]}", cfg.github_base, files, title, body)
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


def style_samples(cfg: Settings, secrets: Secrets, router: Router, budget: dict) -> dict:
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
        try:
            prompt = estilos.style_prompt(style) + SAMPLE_SCENE
            drawn = router.run("image-comic", prompt, route=f"{IMAGES}/{model}")
        except Exception as exc:
            log.warning("Sample %s-%s failed: %s", kind, key, str(exc)[:200])
            continue
        _spend(budget, drawn)
        path = f"{SAMPLES_DIR}/{kind}-{key}.webp"
        files[path] = imagenes.to_webp(drawn.image)[1]  # thumbnail 240x300 is enough for the admin
        made[f"{kind}-{key}"] = "/" + path.removeprefix("public/")
        log.info("Sample %s-%s with %s: %.0f neurons", kind, key, model, drawn.units)
    per = budget["per_model"]
    catalog = {
        "defecto": {"dibujo": cfg.image_style, "modelo": cfg.image_model},
        "neuronas_al_dia": neurons_a_day(router),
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
                "al_dia": int(neurons_a_day(router) // (per.get(m) or v["neurons"])),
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
