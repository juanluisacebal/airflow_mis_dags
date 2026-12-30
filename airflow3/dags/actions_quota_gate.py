"""Spreads the included GitHub Actions usage of the plan (18 $ on Pro) over the month.

Every 10 minutes it adds up what the private repos have spent and compares it with the share of the month that has
gone by, so what one day overspends is taken from the next ones. With nothing left it sets the repo variable `CI_CUPO`
to `agotado`: the `cupo` job of each workflow then fails at the start, showing when there will be balance again
(`CI_CUPO_HASTA`), and the rest is skipped. When the next day opens (1:00 in Madrid in winter, 2:00 in summer) the
blocked runs are re-run one by one, only the newest of each branch, using at most half of the day until 18:00.

To skip the limit: "Re-run all jobs" in GitHub, a manual run, or `[urgente]` in the commit message or PR title.

Variables: `actions_quota_token` (fine-grained; its repo list is the list that is controlled) and, optional,
`actions_quota_monthly_usd`. The state goes in `actions_quota_secret_state`: it holds names of private repos and the UI
masks it because of its name. For the same reason the log prints no names.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task

log = logging.getLogger(__name__)
STATE = "actions_quota_secret_state"


@dag(
    dag_id="actions_quota_gate",
    schedule="*/10 * * * *",
    start_date=datetime(2027, 1, 1, tzinfo=UTC),  # when the included usage of January opens
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["github"],
    default_args={"owner": "juanluisacebal", "retries": 0},
    doc_md=__doc__,
)
def actions_quota_gate():
    @task(execution_timeout=timedelta(minutes=9))
    def check() -> dict:
        from airflow.sdk import Variable

        from actions_quota.core import MONTHLY_USD, new_state, tick
        from actions_quota.github import GitHub

        token = (Variable.get("actions_quota_token", default="") or "").strip()
        if not token:
            log.warning("No actions_quota_token: nothing to do")
            return {}
        monthly = float(Variable.get("actions_quota_monthly_usd", default=None) or MONTHLY_USD)
        state = Variable.get(STATE, default=None, deserialize_json=True) or new_state()
        try:
            report = tick(GitHub(token), state, datetime.now(UTC), monthly)
        except Exception as exc:  # the message of requests carries the URL, with the repo name
            code = getattr(getattr(exc, "response", None), "status_code", "")
            raise RuntimeError(f"GitHub pass failed: {type(exc).__name__} {code}") from None
        Variable.set(STATE, state, serialize_json=True)
        log.info("%s", report)
        if report["errors"]:
            raise RuntimeError(f"{len(report['errors'])} repos kept the old value of CI_CUPO")
        return report

    check()


actions_quota_gate()
