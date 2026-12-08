"""Operators that open and close a LaminDB flow run of a DAG run.

Both run lamindb inside a virtualenv, so the worker needs no lamindb. ``LaminFlow`` adds them to a
DAG around its tasks; they do not make any task a child of the flow run by being in the DAG.
"""

from __future__ import annotations

import warnings
from collections.abc import Sequence
from contextvars import ContextVar
from typing import Any

from airflow.providers.lamin.exceptions import LaminFlowWarning
from airflow.providers.lamin.execution.config import FlowFinishConfig, FlowStartConfig
from airflow.providers.lamin.execution.dag_run import (
    DEFAULT_SCOPE,
    context_flow_run_reference,
    dag_and_run_id,
    dag_run_failed,
    flow_run_params,
    flow_task_ids,
)
from airflow.providers.lamin.execution.environment import (
    RemoteLamin,
    ensure_lamindb_requirement,
    lamin_virtualenv_env,
)
from airflow.providers.lamin.execution.parameters import space_name
from airflow.providers.lamin.execution.requirements import check_lamindb_version
from airflow.providers.lamin.execution.setup import (
    LaminSetup,
    resolve_setup,
    setup_bootstrap_source,
    setup_execution_env,
)
from airflow.providers.lamin.execution.source import build_remote_flow_source
from airflow.providers.lamin.hooks.lamin import LaminHook
from airflow.providers.standard.operators.python import PythonVirtualenvOperator
from airflow.sdk import TriggerRule

# Airflow's BaseOperatorMeta only wraps __init__ of BaseOperator subclasses and expects
# the most-derived class to define one, so each operator repeats its own __init__
# rather than inheriting it from a shared mixin.


_CREATED_BY_LAMIN_FLOW: ContextVar[bool] = ContextVar("lamin_created_by_flow", default=False)
"""Set by ``LaminFlow`` while it adds its flow operators."""

FLOW_INSTANCE_XCOM_KEY = "lamin_instance"
"""XCom key under which the flow init task records the instance of the flow run."""


def lamin_airflow_flow_task(lamin_airflow_config: dict[str, Any]) -> str:
    """Placeholder callable; the flow operators ship generated source under this name."""
    raise NotImplementedError


class _LaminFlowOperator(PythonVirtualenvOperator):
    """Run a ``airflow.providers.lamin.execution.runtime`` function inside a virtualenv.

    Accepts every ``PythonVirtualenvOperator`` argument except ``python_callable``,
    ``op_args`` and ``op_kwargs``. ``lamindb`` is added to ``requirements`` (see
    ``lamindb_version``) unless ``lamindb`` or ``lamindb-core`` is listed.

    :param lamin_conn_id: Airflow connection of type ``lamin`` with the Lamin API key
        and the instance. The virtualenv gets them instead of the worker's ``~/.lamin``.
        ``None`` uses lamindb's own configuration (``LAMIN_API_KEY``,
        ``LAMIN_CURRENT_INSTANCE``, ``~/.lamin``) instead. Templated.
    :param lamin_instance: instance slug (``owner/name``) to connect to; overrides the
        connection's instance. Templated.
    :param lamin_branch: name or uid of the branch the flow run is on; steps default to it. The DAG
        file's transform stays on the branch lamindb finds it on. Templated; only used by the init
        operator.
    :param lamin_space: name or uid of the space the flow run (and the DAG file's transform,
        when first recorded) is created in; steps default to it. Templated; only used by the init
        operator.
    :param lamindb_version: lamindb version to install, 2.8.1 or newer. Defaults to the
        instance's version on LaminHub (with a connection), else the latest. Templated.
    :param lamin_cache_dir: absolute path of a lamindb cache shared between tasks, set as
        ``LAMIN_CACHE_DIR``; overrides the connection's ``cache_dir`` extra. Templated.
    :param lamin_setup: a [`LaminSetup`][airflow.providers.lamin.execution.setup.LaminSetup]
        that prepares the virtualenv; the steps of the DAG must have the same one.
    :param lamin_scope: the flow run to open or close: ``""`` (default) for the DAG run's, else the
        ``scope_id`` of a ``LaminFlow`` whose flow run it is. Tasks are children of the flow run of
        their ``LaminFlow`` scope, which sets this up; it is not an option of single tasks.
    """

    template_fields: Sequence[str] = (
        *PythonVirtualenvOperator.template_fields,
        "lamin_scope",
        "lamin_conn_id",
        "lamin_instance",
        "lamin_space",
        "lamin_branch",
        "lamindb_version",
        "lamin_cache_dir",
    )
    _runtime_function: str

    def __init__(
        self,
        *,
        lamin_conn_id: str | None = LaminHook.default_conn_name,
        lamin_instance: str | None = None,
        lamin_space: str | None = None,
        lamin_branch: str | None = None,
        lamindb_version: str | None = None,
        lamin_cache_dir: str | None = None,
        lamin_setup: LaminSetup | None = None,
        lamin_scope: str = DEFAULT_SCOPE,
        **kwargs: Any,
    ) -> None:
        check_lamindb_version(lamindb_version)
        kwargs.setdefault("expect_airflow", False)
        super().__init__(python_callable=lamin_airflow_flow_task, **kwargs)
        if not _CREATED_BY_LAMIN_FLOW.get():
            warnings.warn(
                f"{type(self).__name__} {self.task_id!r} is not part of a LaminFlow, so no task is a "
                "child of its flow run: LaminDB tasks are standalone unless they are created inside "
                "`with LaminFlow():`, which adds the flow operators itself. `with init >> finish:` and "
                "auto_flow no longer group tasks; replace them with LaminFlow.",
                LaminFlowWarning,
                stacklevel=3,
            )
        self.lamin_scope = lamin_scope
        self.lamin_conn_id = lamin_conn_id
        self.lamin_instance = lamin_instance
        self.lamin_space = lamin_space
        self.lamin_branch = lamin_branch
        self.lamindb_version = lamindb_version
        self.lamin_cache_dir = lamin_cache_dir
        self.lamin_setup = lamin_setup
        resolve_setup(lamin_setup)  # a broken [lamin] setup_class fails when the DAG is parsed

    def get_python_source(self) -> str:
        return build_remote_flow_source(
            function_name=self.python_callable.__name__,
            runtime_function=self._runtime_function,
            bootstrap=setup_bootstrap_source(self.lamin_setup),
        )

    def _runtime_kwargs(self, context: Any) -> dict[str, Any]:
        raise NotImplementedError

    def execute(self, context: Any) -> Any:
        remote = RemoteLamin.resolve(self.lamin_conn_id, self.lamin_instance, self.lamin_cache_dir)
        ensure_lamindb_requirement(self, remote, self.lamindb_version)
        # a single named argument: a **kwargs signature would make PythonOperator pass the whole context
        config_models: dict[str, type[FlowStartConfig] | type[FlowFinishConfig]] = {
            "start_flow_run": FlowStartConfig,
            "finish_flow_run": FlowFinishConfig,
        }
        config_model = config_models[self._runtime_function]
        config = config_model.model_validate({"instance": remote.instance, **self._runtime_kwargs(context)})
        self.op_kwargs = {"lamin_airflow_config": config.model_dump(exclude_unset=True)}
        with lamin_virtualenv_env(self, remote, self._setup_env(context)):
            result = super().execute(context)
        self._after_execute(context, remote)
        return result

    def _setup_env(self, context: Any) -> dict[str, str]:
        return setup_execution_env(self.lamin_setup, context)

    def _after_execute(self, context: Any, remote: RemoteLamin) -> None:
        pass


class LaminFlowInitOperator(_LaminFlowOperator):
    """Start the LaminDB flow run for this DAG run, in a virtualenv.

    Creates (or restarts, on retry) a ``Run`` of the DAG file's ``Transform`` and tags
    it with the DAG run (and ``lamin_scope``) so the tasks of its ``LaminFlow`` scope can find it.
    Create the scope's tasks inside ``with LaminFlow():`` to have it added and wired for you; used
    on its own, the operator is no parent of any task. Returns the flow run uid.

    Marked as an Airflow *setup* task by default, pairing with the *teardown*
    ``LaminFlowFinishOperator``; pass ``is_setup=False`` to opt out. Accepts
    every ``PythonVirtualenvOperator`` argument except ``python_callable``,
    ``op_args`` and ``op_kwargs``.
    """

    _runtime_function = "start_flow_run"

    def __init__(
        self,
        *,
        task_id: str | None = None,
        is_setup: bool = True,
        lamin_conn_id: str | None = LaminHook.default_conn_name,
        lamin_instance: str | None = None,
        lamin_space: str | None = None,
        lamin_branch: str | None = None,
        lamindb_version: str | None = None,
        lamin_cache_dir: str | None = None,
        lamin_setup: LaminSetup | None = None,
        lamin_scope: str = DEFAULT_SCOPE,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            task_id=task_id or flow_task_ids(lamin_scope)[0],
            lamin_conn_id=lamin_conn_id,
            lamin_instance=lamin_instance,
            lamin_space=lamin_space,
            lamin_branch=lamin_branch,
            lamindb_version=lamindb_version,
            lamin_cache_dir=lamin_cache_dir,
            lamin_setup=lamin_setup,
            lamin_scope=lamin_scope,
            **kwargs,
        )
        if is_setup:
            self.as_setup()

    def _runtime_kwargs(self, context: Any) -> dict[str, Any]:
        dag_id, _ = dag_and_run_id(context)
        return {
            "reference": context_flow_run_reference(context, self.lamin_scope),
            "path": context["dag"].fileloc,
            "entrypoint": dag_id,
            "params": flow_run_params(context),
            "space": space_name(self.lamin_space),
            "branch": space_name(self.lamin_branch),
        }

    def _after_execute(self, context: Any, remote: RemoteLamin) -> None:
        # lets steps that use another connection fail early with a clear message
        if remote.instance:
            context["ti"].xcom_push(key=FLOW_INSTANCE_XCOM_KEY, value=remote.instance)


class LaminFlowFinishOperator(_LaminFlowOperator):
    """Close the LaminDB flow run with the outcome of its tasks, in a virtualenv.

    Marked as an Airflow *teardown* task by default: it runs after every other task
    (``trigger_rule=all_done_setup_success``) and is ignored when Airflow decides the
    DAG run state, so a failed step still fails the DAG run. Marks the flow run
    errored if a task failed: one of ``lamin_members`` (all their map indexes) if given, as for
    the finish task of a ``LaminFlow``, else any other task of the DAG run. Pass
    ``is_teardown=False`` together with your own ``trigger_rule`` to opt out. Accepts every
    ``PythonVirtualenvOperator`` argument except ``python_callable``, ``op_args`` and
    ``op_kwargs``.

    :param lamin_members: ids of the tasks whose failure fails the flow run, set by ``LaminFlow``.
        ``None`` (default) looks at every other task of the DAG run.
    """

    template_fields: Sequence[str] = (*_LaminFlowOperator.template_fields, "lamin_members")
    _runtime_function = "finish_flow_run"

    def __init__(
        self,
        *,
        task_id: str | None = None,
        is_teardown: bool = True,
        lamin_conn_id: str | None = LaminHook.default_conn_name,
        lamin_instance: str | None = None,
        lamin_space: str | None = None,
        lamin_branch: str | None = None,
        lamindb_version: str | None = None,
        lamin_cache_dir: str | None = None,
        lamin_setup: LaminSetup | None = None,
        lamin_scope: str = DEFAULT_SCOPE,
        lamin_members: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> None:
        if not is_teardown:
            kwargs.setdefault("trigger_rule", TriggerRule.ALL_DONE)
        super().__init__(
            task_id=task_id or flow_task_ids(lamin_scope)[1],
            lamin_conn_id=lamin_conn_id,
            lamin_instance=lamin_instance,
            lamin_space=lamin_space,
            lamin_branch=lamin_branch,
            lamindb_version=lamindb_version,
            lamin_cache_dir=lamin_cache_dir,
            lamin_setup=lamin_setup,
            lamin_scope=lamin_scope,
            **kwargs,
        )
        self.lamin_members = None if lamin_members is None else list(lamin_members)
        if is_teardown:
            self.as_teardown()

    def _setup_env(self, context: Any) -> dict[str, str]:
        # closing the flow run matters more than the setup's environment: without it the run would
        # stay started, e.g. when execution_env() can't read a Variable
        try:
            return super()._setup_env(context)
        except Exception:
            self.log.warning(
                "lamin_setup.execution_env() failed; closing the flow run without its variables",
                exc_info=True,
            )
            return {}

    def _runtime_kwargs(self, context: Any) -> dict[str, Any]:
        return {
            "reference": context_flow_run_reference(context, self.lamin_scope),
            "success": not dag_run_failed(context, self.task_id, self.log, self.lamin_members),
        }
