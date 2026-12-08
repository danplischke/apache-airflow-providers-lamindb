"""``LaminFlow``: an optional flow run around some of a DAG's LaminDB tasks.

A tracked LaminDB task is standalone unless it is created inside ``with LaminFlow():``. On exit the
block adds the flow init and finish tasks of its flow run and gives the block's tracked tasks the
scope they run in. Parse-time only: no lamindb is imported, and the scope reaches the workers as the
plain ``lamin_scope`` argument of the tasks, which Airflow serializes with them.
"""

from __future__ import annotations

import warnings
from collections.abc import Collection
from contextvars import ContextVar, Token
from typing import Any

from airflow.exceptions import AirflowException
from airflow.providers.lamin.exceptions import LaminFlowWarning
from airflow.providers.lamin.execution.dag_run import DEFAULT_SCOPE, flow_task_ids, validate_scope_id
from airflow.providers.lamin.operators.flow import (
    _CREATED_BY_LAMIN_FLOW,
    LaminFlowFinishOperator,
    LaminFlowInitOperator,
)
from airflow.providers.lamin.operators.step import RemoteLaminStepMixin, check_same_setup, task_setting
from airflow.sdk.definitions._internal.contextmanager import DagContext

__all__ = ["LaminFlow"]

_active: ContextVar[LaminFlow | None] = ContextVar("lamin_flow_scope", default=None)

# set by the scope itself
_RESERVED = ("dag", "task_id", "task_group", "lamin_scope", "lamin_members")


def _is_step(task: Any) -> bool:
    """Whether ``task`` is a LaminDB step (mapped or not) that records itself, so a scope parents it."""
    operator_class = getattr(task, "operator_class", type(task))  # mapped tasks hold their class
    if not (isinstance(operator_class, type) and issubclass(operator_class, RemoteLaminStepMixin)):
        return False
    return bool(task_setting(task, "track"))


class LaminFlow:
    """Group the tracked LaminDB tasks created in the block under one flow run per DAG run.

    ::

        with DAG("pipeline"):
            standalone = extract()
            with LaminFlow(lamindb_version="2.11"):
                curate(extract())

    Every task invocation created in the block is a member: normal and mapped ones, plain Airflow
    tasks and ``track=False`` tasks too, also inside task groups. A task created outside the block
    and only wired inside it is not. On exit the block adds a ``LaminFlowInitOperator`` upstream of
    the members that have no upstream member and a ``LaminFlowFinishOperator`` downstream of those
    that have no downstream member, paired as Airflow's setup and teardown. Tracked members are
    children of the flow run; the finish task marks it errored when a member failed, any map index
    included.

    A DAG can have one default scope. More scopes need a stable ``scope_id``, which names their
    tasks and flow run. Scopes can't be nested. If the block raises, nothing is wired.

    :param scope_id: letters, digits, ``_`` and ``-``; ``None`` for the DAG's default scope.
    :param flow_operator_kwargs: arguments of both flow operators: ``lamin_conn_id``,
        ``lamin_instance``, ``lamin_setup``, ``lamindb_version``, ``requirements`` and any
        ``PythonVirtualenvOperator`` argument. Nothing is borrowed from the tasks in the block.
    """

    def __init__(self, scope_id: str | None = None, **flow_operator_kwargs: Any) -> None:
        if scope_id is not None:
            validate_scope_id(scope_id)
        if reserved := sorted(set(_RESERVED) & flow_operator_kwargs.keys()):
            raise TypeError(f"LaminFlow sets {', '.join(reserved)} itself; don't pass them")
        self.scope_id = scope_id
        self.flow_operator_kwargs = flow_operator_kwargs
        self._dag: Any = None
        self._before: Collection[str] = ()
        self._token: Token[LaminFlow | None] | None = None

    @property
    def scope(self) -> str:
        """The ``lamin_scope`` of its tasks: ``""`` for the default scope, else the id."""
        return self.scope_id or DEFAULT_SCOPE

    def __enter__(self) -> LaminFlow:
        active = _active.get()
        if active is not None:
            raise AirflowException(
                "LaminFlow scopes can't be nested: "
                f"{self._describe()} was entered inside {active._describe()}. Close the first "
                "scope, or give the tasks to one of them."
            )
        dag = DagContext.get_current()
        if dag is None:
            raise AirflowException("LaminFlow must be used inside a DAG, as `with LaminFlow():`")
        if self.scope_id is not None:
            validate_scope_id(self.scope_id, dag.dag_id)
        self._check_unused(dag)
        self._dag = dag
        self._before = frozenset(dag.task_dict)
        self._token = _active.set(self)
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            if exc_type is None:
                self._wire()
        finally:
            if self._token is not None:
                _active.reset(self._token)
            self._token = self._dag = None
            self._before = ()

    def _describe(self) -> str:
        return f"LaminFlow({self.scope_id!r})" if self.scope_id else "the default LaminFlow"

    def _check_unused(self, dag: Any) -> None:
        if any(
            isinstance(task, LaminFlowInitOperator) and task.lamin_scope == self.scope
            for task in dag.task_dict.values()
        ):
            what = (
                f"scope_id {self.scope_id!r} is already used in DAG {dag.dag_id!r}"
                if self.scope_id
                else f"DAG {dag.dag_id!r} already has a default LaminFlow; give each further scope "
                'a stable scope_id, as `LaminFlow("enrich")`'
            )
            raise AirflowException(f"{self._describe()}: {what}")

    def _wire(self) -> None:
        dag = self._dag
        members = {
            task_id: dag.task_dict[task_id] for task_id in dag.task_dict if task_id not in self._before
        }
        if not members:
            warnings.warn(
                f"{self._describe()} in DAG {dag.dag_id!r} has no tasks; it adds no flow run.",
                LaminFlowWarning,
                stacklevel=3,
            )
            return
        init_id, finish_id = flow_task_ids(self.scope)
        created_by_flow = _CREATED_BY_LAMIN_FLOW.set(True)
        try:
            init = LaminFlowInitOperator(
                dag=dag, task_id=init_id, lamin_scope=self.scope, **self.flow_operator_kwargs
            )
            finish = LaminFlowFinishOperator(
                dag=dag,
                task_id=finish_id,
                lamin_scope=self.scope,
                lamin_members=list(members),
                **self.flow_operator_kwargs,
            )
        finally:
            _CREATED_BY_LAMIN_FLOW.reset(created_by_flow)
        steps = [task for task in members.values() if _is_step(task)]
        try:
            for step in steps:  # validate everything before changing any task
                check_same_setup(step, init, finish)
        except Exception:
            for flow_task in (init, finish):  # leave the DAG as it was before the block's wiring
                dag._remove_task(flow_task.task_id)
            raise
        for step in steps:
            self._scope(step)
        roots = [t for t in members.values() if not t.upstream_task_ids & members.keys()]
        leaves = [t for t in members.values() if not t.downstream_task_ids & members.keys()]
        for root in roots:
            init >> root
        for leaf in leaves:
            leaf >> finish
        init >> finish

    def _scope(self, task: Any) -> None:
        if hasattr(task, "partial_kwargs"):  # mapped: created when it runs, from its partial arguments
            task.partial_kwargs["lamin_scope"] = self.scope
        else:
            task.lamin_scope = self.scope
