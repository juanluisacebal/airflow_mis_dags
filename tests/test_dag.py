"""The airflow3 DAG folder imports cleanly in Airflow (skipped where Airflow is not installed)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

DAGS = Path(__file__).resolve().parents[1] / "airflow3" / "dags"


def test_dagbag_has_no_import_errors():
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:  # Airflow < 3.1
        from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.get_dag("devocionales_pipeline")
    assert dag is not None
    assert {t.task_id for t in dag.tasks} == {"discover", "process", "report", "audios"}
    assert dag.timetable.summary == "0 * * * *"
    assert str(dag.timetable._timezone.name) == "Europe/Madrid"
    assert dag.max_active_runs == 1

    img = bag.get_dag("devocionales_imagenes")
    assert img is not None and img.timetable.summary == "30 * * * *"

    check = bag.get_dag("ai_router_check")
    assert check is not None and not check.timetable.can_be_scheduled  # manual runs only

    quota = bag.get_dag("actions_quota_gate")
    assert quota is not None and quota.timetable.expression == "*/10 * * * *"
    assert not quota.is_paused_upon_creation  # nobody has to turn it on
    assert quota.start_date.isoformat() == "2027-01-01T00:00:00+00:00"  # but it does nothing before that
