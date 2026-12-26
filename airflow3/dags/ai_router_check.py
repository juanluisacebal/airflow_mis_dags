"""Manual check of the AI router: one small call per alias with the keys already in Airflow.

It publishes nothing. Trigger it after editing the Variable `ai_router_config`: the log and the returned value
say which model answered each alias. `aliases` checks only some of them (empty = all). Each run spends one text
request and one image (about 104 Cloudflare neurons) of the free allowances.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.sdk import dag, task

log = logging.getLogger(__name__)

PROMPTS = {
    "text": "Resume en una frase: la constancia en lo pequeño da fruto con el tiempo.",
    "image": "Simple flat comic illustration of a person watering a small plant at sunrise, no text",
}


@dag(
    dag_id="ai_router_check",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["ai_router"],
    default_args={"owner": "juanluisacebal", "retries": 0},
    doc_md=__doc__,
    params={"aliases": []},
)
def ai_router_check():
    @task(execution_timeout=timedelta(minutes=20))
    def check(params=None) -> dict:
        from ai_router.core import RouterError
        from ai_router.variables import router

        ai = router()
        known = ai.cfg["aliases"]
        report, failed = {}, []
        for alias in (params or {}).get("aliases") or list(known):
            try:
                out = ai.run(alias, PROMPTS[known.get(alias, {}).get("type", "text")])
                report[alias] = {"route": out.route, "answer": out.text[:300] or f"image, {len(out.image)} bytes"}
            except RouterError as exc:
                failed.append(alias)
                report[alias] = {"error": str(exc)[:300]}
            log.info("%s: %s", alias, report[alias])
        if failed:
            raise RuntimeError(f"Aliases without answer: {', '.join(failed)}. {report}")
        return report

    check()


ai_router_check()
