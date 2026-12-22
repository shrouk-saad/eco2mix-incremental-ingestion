"""DAG integrity tests. Skipped when Airflow is not installed (the CI `airflow` job installs it)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS))  # examples are disabled by AIRFLOW__CORE__LOAD_EXAMPLES
    assert bag.import_errors == {}
    return bag.get_dag("eco2mix_incremental")


def test_dag_loads(dag):
    assert dag is not None


def test_task_order(dag):
    assert dag.task_dict["load"].downstream_task_ids == {"quality_checks", "report"}
    assert dag.task_dict["quality_checks"].downstream_task_ids == {"report"}
    assert dag.task_dict["report"].downstream_task_ids == set()


def test_schedule_and_safety_settings(dag):
    assert dag.schedule == "17 */6 * * *" or str(dag.timetable.summary) == "17 */6 * * *"
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert dag.task_dict["load"].retries == 2
    assert dag.task_dict["quality_checks"].retries == 0
