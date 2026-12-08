from __future__ import annotations

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.serialization.serialized_objects import DagSerialization

EXAMPLES = Path(__file__).parents[2] / "system" / "lamin"
DEV_DAGS = Path(__file__).parents[3] / "dev" / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(EXAMPLES))


def test_example_dags_import(dagbag):
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == [
        "example_lamin_artifact_events",
        "example_lamin_branch_comments",
        "example_lamin_branch_review",
        "example_lamin_record_events",
        "example_lamin_sensors",
        "lamin_example_connect",
        "lamin_example_fail",
        "lamin_example_mapped",
        "lamin_example_ok",
        "lamin_example_operators",
        "lamin_example_params",
        "lamin_example_scopes",
        "lamin_example_setup",
        "lamin_example_standalone",
    ]


def test_example_dags_serialize(dagbag):
    for dag in dagbag.dags.values():
        serialized = DagSerialization.to_dict(dag)
        assert serialized["dag"]["dag_id"] == dag.dag_id


def test_watchers_use_lamin_triggers(dagbag):
    serialized = str(DagSerialization.to_dict(dagbag.dags["example_lamin_artifact_events"]))
    assert "airflow.providers.lamin.triggers.records.LaminArtifactEventTrigger" in serialized
    assert "lamin_new_fastqs_watcher" in serialized


@pytest.mark.parametrize(
    ("hosted", "dag_ids"),
    [
        (False, ["lamin_showcase", "lamin_showcase_scope"]),
        (True, ["lamin_showcase", "lamin_showcase_on_table", "lamin_showcase_scope"]),
    ],
)
def test_standalone_dags_import(monkeypatch, hosted, dag_ids):
    if hosted:
        monkeypatch.setenv("AIRFLOW_CONN_LAMIN_DEFAULT", '{"conn_type": "lamin"}')
    else:
        monkeypatch.delenv("AIRFLOW_CONN_LAMIN_DEFAULT", raising=False)
    dagbag = DagBag(dag_folder=str(DEV_DAGS))
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == dag_ids
    for dag in dagbag.dags.values():
        DagSerialization.to_dict(dag)
