"""Illustrations of the devotionals of Paz y Esperanza Albacete, a few at a time.

Every hour at :30 it asks the web (control API) which published devotionals have no image (regenerate
requests first, then newest) and draws `images_per_run` of them, at most `images_per_day` a day (Variable
devocionales_config). Gemini writes a simple scene from the title and key points; Cloudflare Workers AI
draws it with the drawing style and model chosen in the web admin (default: simple comic, FLUX.2 klein
4B), cropped to 4:5 for phones. Images and the image fields of the front matter (never the text) go to
the web repo in one pull request. Hidden devotionals are skipped.

Budget: the free Workers AI allowance is 10,000 neurons a UTC day. The neurons used today and those
measured per model live in the Variable devocionales_imagenes_state; the run stops when the next image
would go over, and a 429 / quota error stops the images until the next UTC day.

While batching is on (devocionales_config.batch_every_days / batch_until) it draws only every few days, up
to `images_per_batch` images in one PR, so the web CI runs once per batch.

Manual runs: style_samples=true draws one sample per drawing style and per model for the admin (counted
in the budget); sample_models compares models on one devotional without publishing anything.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk import Variable, dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from devocionales import pipeline
from devocionales.config import IMAGES_STATE_VARIABLE
from devocionales.variables import load_secrets, load_settings

log = logging.getLogger(__name__)


@dag(
    dag_id="devocionales_imagenes",
    schedule=CronTriggerTimetable("30 * * * *", timezone="Europe/Madrid"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["pazyesperanza", "devocionales"],
    default_args={"owner": "juanluisacebal", "retries": 0},
    doc_md=__doc__,
    params={"sample_models": [], "sample_title": "", "sample_points": [], "style_samples": False},
)
def devocionales_imagenes():
    @task(execution_timeout=timedelta(minutes=30))
    def illustrate(params=None) -> list[dict] | dict:
        cfg, secrets = load_settings(), load_secrets()
        pipeline.apply_web_settings(cfg, pipeline.web_control(cfg, secrets))
        if models := (params or {}).get("sample_models"):
            # Manual run to compare image models: nothing is published and the daily count is not touched.
            fallback = {
                "id": "muestra",
                "titulo": params.get("sample_title", ""),
                "puntos": params.get("sample_points", []),
            }
            return pipeline.sample_images(cfg, secrets, list(models), fallback)
        today = datetime.now(UTC).date().isoformat()  # Workers AI allowance resets at 00:00 UTC
        state = Variable.get(IMAGES_STATE_VARIABLE, default={}, deserialize_json=True) or {}
        if state.get("day") != today:  # neurons measured per model are kept across days
            state = {
                "day": today,
                "count": 0,
                "quota_out": False,
                "neurons": 0.0,
                "per_model": state.get("per_model", {}),
                "last_pr": state.get("last_pr", ""),
            }
        budget = {"neurons": state.get("neurons", 0.0), "per_model": state.get("per_model", {})}
        if (params or {}).get("style_samples"):
            # Manual run: one sample per drawing style and per model for the admin, counted in today's budget.
            catalog = pipeline.style_samples(cfg, secrets, budget)
            state.update(neurons=budget["neurons"], per_model=budget["per_model"])
            Variable.set(IMAGES_STATE_VARIABLE, state, serialize_json=True)
            return catalog
        if not cfg.images_enabled:
            log.info("images_enabled is false in devocionales_config: nothing to do")
            return []
        if not (secrets.cf_ai_token and secrets.github_token):
            log.warning("Missing Variable devocionales_cf_ai_token or devocionales_github_token")
            return []
        if state.get("quota_out"):
            log.info("Workers AI quota used up today: no images until 00:00 UTC")
            return []
        per_run = cfg.images_per_run
        if pipeline.batching(cfg):
            if not pipeline.batch_due(cfg, state.get("last_pr", "")):
                log.info("Batching: last images PR at %s; nothing drawn now", state.get("last_pr"))
                return []
            per_run = cfg.images_per_batch
        left = max(0, min(per_run, cfg.images_per_day - state["count"]))
        log.info(
            "Images today: %d of %d (%.0f of %d neurons); this run: up to %d",
            state["count"],
            cfg.images_per_day,
            budget["neurons"],
            cfg.image_daily_neurons,
            left,
        )
        done, quota_out = pipeline.illustrate(cfg, secrets, left, budget)
        if done:
            state["last_pr"] = datetime.now(UTC).isoformat(timespec="seconds")
        state.update(
            count=state["count"] + len(done),
            quota_out=quota_out,
            neurons=budget["neurons"],
            per_model=budget["per_model"],
        )
        Variable.set(IMAGES_STATE_VARIABLE, state, serialize_json=True)
        pipeline.report_status(
            cfg,
            secrets,
            "imagenes",
            {
                **{k: state.get(k) for k in ("day", "count", "neurons", "quota_out", "per_model")},
                "neuronas_al_dia": cfg.image_daily_neurons,
                "tope_dia": cfg.images_per_day,
                "hechas": [{"id": d["id"], "estilo": d.get("style"), "modelo": d.get("model")} for d in done],
            },
        )
        return done

    illustrate()


devocionales_imagenes()
