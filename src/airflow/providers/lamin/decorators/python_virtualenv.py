"""``@task.lamin_virtualenv``: run the function as a LaminDB step inside a virtualenv."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from airflow.providers.lamin.execution.environment import (
    RemoteLamin,
    ensure_lamindb_requirement,
    lamin_virtualenv_env,
)
from airflow.providers.lamin.execution.requirements import check_lamindb_version
from airflow.providers.lamin.execution.setup import LaminSetup, resolve_setup, setup_execution_env
from airflow.providers.lamin.hooks.lamin import LaminHook
from airflow.providers.lamin.operators.step import RemoteLaminStepMixin, reject_auto_flow
from airflow.providers.standard.decorators.python_virtualenv import _PythonVirtualenvDecoratedOperator
from airflow.sdk.bases.decorator import task_decorator_factory

if TYPE_CHECKING:
    from airflow.providers.lamin.execution.parameters import ExcludeTemplated


class LaminVirtualenvDecoratedOperator(RemoteLaminStepMixin, _PythonVirtualenvDecoratedOperator):
    """``@task.lamin_virtualenv``: LaminDB step inside a virtualenv."""

    custom_operator_name = "@task.lamin_virtualenv"
    template_fields: Sequence[str] = (
        *_PythonVirtualenvDecoratedOperator.template_fields,
        "lamin_scope",
        "lamin_conn_id",
        "lamin_instance",
        "lamin_space",
        "lamin_branch",
        "lamindb_version",
        "lamin_cache_dir",
    )

    # the lamindb arguments are repeated here so that DAG default_args reach them
    def __init__(
        self,
        *,
        lamin_conn_id: str | None = LaminHook.default_conn_name,
        lamin_instance: str | None = None,
        lamin_space: str | None = None,
        lamin_branch: str | None = None,
        lamin_create_branch: bool = False,
        lamin_setup: LaminSetup | None = None,
        lamindb_version: str | None = None,
        lamin_cache_dir: str | None = None,
        lamin_exclude_params: Sequence[str] = (),
        lamin_exclude_templated: ExcludeTemplated = "secrets",
        **kwargs: Any,
    ) -> None:
        check_lamindb_version(lamindb_version)
        super().__init__(
            lamin_conn_id=lamin_conn_id,
            lamin_instance=lamin_instance,
            lamin_space=lamin_space,
            lamin_branch=lamin_branch,
            lamin_create_branch=lamin_create_branch,
            lamin_setup=lamin_setup,
            lamin_exclude_params=lamin_exclude_params,
            lamin_exclude_templated=lamin_exclude_templated,
            **kwargs,
        )
        self.lamindb_version = lamindb_version
        self.lamin_cache_dir = lamin_cache_dir

    @contextmanager
    def _lamin_environment(self, remote: RemoteLamin, context: Any) -> Iterator[None]:
        ensure_lamindb_requirement(self, remote, self.lamindb_version)
        with lamin_virtualenv_env(self, remote, setup_execution_env(self.lamin_setup, context)):
            yield


def lamin_virtualenv_task(
    python_callable: Callable[..., Any] | None = None,
    multiple_outputs: bool | None = None,
    **kwargs: Any,
):
    """``@task.lamin_virtualenv``: run the function as a LaminDB step inside a virtualenv.

    Accepts every ``@task.virtualenv`` argument, plus:

    - ``lamin_conn_id``: Airflow connection of type ``lamin`` with the Lamin API key
      and the instance; default ``lamin_default``. The virtualenv gets them instead of
      the worker's ``~/.lamin``. ``None`` uses lamindb's own configuration instead.
      Templated, e.g. from an upstream task's XCom.
    - ``lamin_instance``: instance slug to connect to; overrides the connection's. Templated.
    - ``lamin_space``: name or uid of the space for the step run and the records the
      function saves; defaults to the flow run's space. Templated.
    - ``lamin_branch``: name or uid of the branch for the step run and the records the
      function saves; defaults to the flow run's branch. Templated.
    - ``lamin_create_branch``: create ``lamin_branch`` if it doesn't exist, in
      ``lamin_space``, else the flow run's, else lamindb's default space. Default ``False``; needs
      ``lamin_branch``.
    - ``lamindb_version``: version of ``lamindb`` added to ``requirements`` unless
      you list lamindb yourself, 2.8.1 or newer; defaults to the instance's version on
      LaminHub (with a connection), else the latest. Templated, e.g. per mapped task.
    - ``lamin_cache_dir``: absolute path of a lamindb cache shared between tasks, set as
      ``LAMIN_CACHE_DIR``; overrides the connection's ``cache_dir`` extra. Templated.
    - ``track``: record the call in LaminDB. Default ``True``; with ``False`` the
      function runs exactly as under ``@task.virtualenv``, and lamindb is not added
      to ``requirements``.
    - ``lamin_setup``: a ``LaminSetup`` that prepares the virtualenv: bootstrap code and
      environment variables resolved when the task runs. Give all LaminDB tasks of a DAG
      the same one, e.g. through ``default_args``.
    - ``connect``: with ``track=False``, still install lamindb and connect to the
      instance with the connection's credentials before the function runs, without
      recording a step or needing a flow run. Default ``False``.
    - ``lamin_exclude_params``: names of parameters (or ``**kwargs`` keys) not to
      record; the function still gets them.
    - ``lamin_exclude_templated``: ``"secrets"`` (default) doesn't record arguments
      whose template reads an Airflow Variable or Connection (``var``, ``conn``),
      ``"all"`` no templated argument, ``"none"`` records them all. Arguments that
      contain a secret Airflow masks in logs are never recorded.

    The step is standalone unless it is created inside a ``LaminFlow`` block. The worker needs no
    lamindb.
    """
    reject_auto_flow(kwargs)
    # mapped steps aren't initialised when the DAG is parsed; check the [lamin] setup_class here
    if kwargs.get("track", True) or kwargs.get("connect", False):
        resolve_setup(kwargs.get("lamin_setup"))
    return task_decorator_factory(
        python_callable=python_callable,
        multiple_outputs=multiple_outputs,
        decorated_operator_class=LaminVirtualenvDecoratedOperator,
        **kwargs,
    )
