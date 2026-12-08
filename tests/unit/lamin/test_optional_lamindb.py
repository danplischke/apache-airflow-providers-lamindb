"""The package must work on a worker without lamindb: LaminDB only runs in virtualenvs and pods."""

from __future__ import annotations

import subprocess
import sys
from unittest.mock import MagicMock

import pytest

from airflow.providers.lamin.operators import step as lamin_step
from airflow.providers.lamin.operators.flow import LaminFlowInitOperator


@pytest.fixture
def no_lamindb(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("lamindb", "lamindb_setup"):
        monkeypatch.setitem(sys.modules, name, None)  # makes `import lamindb` raise ImportError


def test_import_does_not_need_lamindb() -> None:
    code = (
        "import sys\n"
        "sys.modules['lamindb'] = sys.modules['lamindb_setup'] = None\n"
        "import airflow.providers.lamin, airflow.providers.lamin.get_provider_info\n"
        "import airflow.providers.lamin.decorators.python_virtualenv\n"
        "import airflow.providers.lamin.decorators.kubernetes\n"
        "from airflow.providers.lamin import LaminFlow\n"
        "import airflow.providers.lamin.flow\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_flow_scopes_work_without_lamindb_on_worker(no_lamindb: None) -> None:
    from airflow.sdk import DAG, task

    from airflow.providers.lamin import LaminFlow

    def a() -> None:
        pass

    with DAG("d", schedule=None) as dag, LaminFlow():
        task.lamin_virtualenv(a)()

    assert {"a", "lamin_flow_init", "lamin_flow_finish"} == set(dag.task_ids)


@pytest.mark.usefixtures("lamin_connection")
def test_venv_operator_works_without_lamindb_on_worker(no_lamindb: None, make_context) -> None:
    op = LaminFlowInitOperator()

    captured = {}

    def fake_venv_execute(self, context):
        captured["source"] = self.get_python_source()
        captured["op_kwargs"] = self.op_kwargs

    from airflow.providers.standard.operators.python import PythonVirtualenvOperator

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(PythonVirtualenvOperator, "execute", fake_venv_execute)
        op.execute(make_context())

    assert captured["op_kwargs"]["lamin_airflow_config"]["instance"] == "owner/name"
    assert "def lamin_airflow_flow_task(lamin_airflow_config):" in captured["source"]
    assert op.requirements[0] == "lamindb==2.11.0"


def test_venv_step_works_without_lamindb_on_worker(no_lamindb: None, make_context) -> None:
    from airflow.sdk import dag, task

    @dag
    def test_dag():
        @task.lamin_virtualenv(lamin_conn_id=None)
        def step():
            return 1

        step()

    op = test_dag().get_task("step")
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(lamin_step, "dag_source", MagicMock(return_value="# dag"))
        mp.setattr(type(op).__mro__[2], "execute", lambda self, context: self.get_python_source())
        source = op.execute(make_context())
    assert "'instance': None" in source
    assert op.requirements[0] == "lamindb>=2.8.1"
