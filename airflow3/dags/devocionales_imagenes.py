"""Illustrations of the devotionals of Paz y Esperanza Albacete: at most a few images a day.

Once a day it asks the web (control API) which published devotionals have no image, newest first, and
draws up to `images_per_day` of them (Variable devocionales_config): Gemini writes a simple scene from the
title and key points, Cloudflare Workers AI (FLUX.1 schnell) draws it as a flat comic, cropped to 4:5 for
phones. Images and front matter go to the web repo in one pull request. Removing an image in the web admin
puts that devotional back in the queue; hidden devotionals are skipped. The daily count lives in the
Variable devocionales_imagenes_state, so manual runs never go over the cap.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import Variable, dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from devocionales import pipeline
from devocionales.config import IMAGES_STATE_VARIABLE
from devocionales.variables import load_secrets, load_settings

log = logging.getLogger(__name__)
MADRID = ZoneInfo("Europe/Madrid")


@dag(
    dag_id="devocionales_imagenes",
    schedule=CronTriggerTimetable("30 5 * * *", timezone="Europe/Madrid"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["pazyesperanza", "devocionales"],
    default_args={"owner": "juanluisacebal", "retries": 0},
    doc_md=__doc__,
)
def devocionales_imagenes():
    @task(execution_timeout=timedelta(minutes=30))
    def illustrate() -> list[dict]:
        cfg, secrets = load_settings(), load_secrets()
        if not cfg.images_enabled:
            log.info("images_enabled is false in devocionales_config: nothing to do")
            return []
        if not (secrets.cf_ai_token and secrets.github_token):
            log.warning("Missing Variable devocionales_cf_ai_token or devocionales_github_token")
            return []
        today = datetime.now(MADRID).date().isoformat()
        state = Variable.get(IMAGES_STATE_VARIABLE, default={}, deserialize_json=True) or {}
        used = state.get("count", 0) if state.get("day") == today else 0
        left = max(0, cfg.images_per_day - used)
        log.info("Images today: %d of %d", used, cfg.images_per_day)
        done = pipeline.illustrate(cfg, secrets, left)
        Variable.set(IMAGES_STATE_VARIABLE, {"day": today, "count": used + len(done)}, serialize_json=True)
        return done

    illustrate()


devocionales_imagenes()
