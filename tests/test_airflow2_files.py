"""The airflow2 DAGs keep their files in the data folder (`ruta_files`), never in the world-writable /tmp.

Airflow 2 is not installed in CI, so its modules (and pandas) are replaced by mocks.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock

import pytest

DAGS = Path(__file__).resolve().parents[1] / "airflow2" / "dags"
MOCKED = (
    "airflow",
    "airflow.models",
    "airflow.operators",
    "airflow.operators.bash",
    "airflow.operators.python",
    "airflow.utils",
    "airflow.utils.dates",
    "pandas",
)


@pytest.fixture
def load(monkeypatch, tmp_path):
    """Import an airflow2 DAG file with `ruta_files` and `ruta_airflow` inside tmp_path."""
    default_args = {
        "start_date": "2026-01-01",
        "retry_delay_minutes": 5,
        "catchup": False,
        "schedule_interval": "@daily",
    }
    variables = {
        "default_args": json.dumps(default_args),
        "ruta_files": str(tmp_path / "files"),
        "ruta_airflow": str(tmp_path / "airflow"),
        "email_notification": "",
    }

    def get(key, default_var=None, deserialize_json=False):
        value = variables.get(key, default_var)
        return json.loads(value) if deserialize_json else value

    for name in MOCKED:
        monkeypatch.setitem(sys.modules, name, MagicMock())
    sys.modules["airflow.models"].Variable.get = get

    def _load(name: str) -> ModuleType:
        spec = importlib.util.spec_from_file_location(f"airflow2_{name}", DAGS / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    return _load


def test_watch_dag_keeps_its_hash_in_the_data_folder(load, tmp_path):
    (tmp_path / "files").mkdir()
    project = tmp_path / "airflow" / "challenge_graphql_nlp_api"
    project.mkdir(parents=True)
    (project / "app.py").write_text("print(1)\n")

    dag = load("SERVER_watch_challenge_graphql_api_nlp")
    assert dag.detect_changes() == "rebuild_docker"
    assert (tmp_path / "files" / "challenge_graphql_hash.txt").exists()
    assert dag.detect_changes() == "skip_rebuild"
    (project / "app.py").write_text("print(2)\n")
    assert dag.detect_changes() == "rebuild_docker"


def test_musicbrainz_dag_writes_in_the_data_folder(load, tmp_path, monkeypatch):
    dag = load("API_CSV_VDD")
    out = tmp_path / "files" / "musicbrainz_data"
    assert Path(dag.OUTPUT_DIR) == out
    assert not out.exists()  # importing the DAG touches nothing on disk

    monkeypatch.setattr(dag, "get_artist_mbid", lambda name: None)
    dag.extract_musicbrainz_data()
    assert (out / "nodos.csv").exists() and (out / "aristas.csv").exists()

    dag.top10_aristas()
    assert dag.pd.read_csv.call_args.args[0] == str(out / "aristas.csv")
