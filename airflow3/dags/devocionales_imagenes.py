"""Illustrations of the devotionals of Paz y Esperanza Albacete, a few at a time.

Every hour at :30 it asks the web (control API) which published devotionals have no image, newest
first, and draws `images_per_run` of them, at most `images_per_day` a day (Variable devocionales_config).
Gemini writes a simple scene from the title and key points, Cloudflare Workers AI (FLUX.1 schnell) draws
it as a flat comic, cropped to 4:5 for phones. Images and the image fields of the front matter (never
the text) go to the web repo in one pull request. Removing an image in the web admin puts that
devotional back in the queue; hidden devotionals are skipped. The daily count (UTC day, when the free
Workers AI allowance resets) lives in the Variable devocionales_imagenes_state, so manual runs never go
over the cap; a 429 / quota error stops the images until the next UTC day.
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
    params={"sample_models": [], "sample_title": "", "sample_points": []},
)
def devocionales_imagenes():
    @task(execution_timeout=timedelta(minutes=30))
    def illustrate(params=None) -> list[dict] | dict:
        cfg, secrets = load_settings(), load_secrets()
        if models := (params or {}).get("sample_models"):
            # Manual run to compare image models: nothing is published and the daily count is not touched.
            fallback = {
                "id": "muestra",
                "titulo": params.get("sample_title", ""),
                "puntos": params.get("sample_points", []),
            }
            return pipeline.sample_images(cfg, secrets, list(models), fallback)
        if not cfg.images_enabled:
            log.info("images_enabled is false in devocionales_config: nothing to do")
            return []
        if not (secrets.cf_ai_token and secrets.github_token):
            log.warning("Missing Variable devocionales_cf_ai_token or devocionales_github_token")
            return []
        today = datetime.now(UTC).date().isoformat()  # Workers AI allowance resets at 00:00 UTC
        state = Variable.get(IMAGES_STATE_VARIABLE, default={}, deserialize_json=True) or {}
        if state.get("day") != today:
            state = {"day": today, "count": 0, "quota_out": False}
        if state.get("quota_out"):
            log.info("Workers AI quota used up today: no images until 00:00 UTC")
            return []
        left = max(0, min(cfg.images_per_run, cfg.images_per_day - state["count"]))
        log.info("Images today: %d of %d; this run: %d", state["count"], cfg.images_per_day, left)
        done, quota_out = pipeline.illustrate(cfg, secrets, left)
        state.update(count=state["count"] + len(done), quota_out=quota_out)
        Variable.set(IMAGES_STATE_VARIABLE, state, serialize_json=True)
        return done

    illustrate()


devocionales_imagenes()
