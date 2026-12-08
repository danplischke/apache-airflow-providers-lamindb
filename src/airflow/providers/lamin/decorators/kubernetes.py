"""``@task.lamin_kubernetes``: run the function as a LaminDB step in a Kubernetes pod."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.lamin.execution.setup import LaminSetup, resolve_setup
from airflow.providers.lamin.hooks.lamin import LaminHook
from airflow.providers.lamin.operators.step import RemoteLaminStepMixin, reject_auto_flow
from airflow.sdk.bases.decorator import task_decorator_factory

if TYPE_CHECKING:
    from airflow.providers.lamin.execution.parameters import ExcludeTemplated


def _lamin_kubernetes_decorated_operator_class() -> type:
    from airflow.providers.cncf.kubernetes.decorators.kubernetes import _KubernetesDecoratedOperator

    class LaminKubernetesDecoratedOperator(RemoteLaminStepMixin, _KubernetesDecoratedOperator):
        """``@task.lamin_kubernetes``: LaminDB step in a Kubernetes pod."""

        custom_operator_name = "@task.lamin_kubernetes"
        template_fields: Sequence[str] = (
            *_KubernetesDecoratedOperator.template_fields,
            "lamin_scope",
            "lamin_conn_id",
            "lamin_instance",
            "lamin_space",
            "lamin_branch",
        )

        # BaseOperatorMeta expects the most-derived class to define __init__; the lamindb
        # arguments are repeated here so that DAG default_args reach them
        def __init__(
            self,
            *,
            lamin_conn_id: str | None = LaminHook.default_conn_name,
            lamin_instance: str | None = None,
            lamin_space: str | None = None,
            lamin_branch: str | None = None,
            lamin_create_branch: bool = False,
            lamin_setup: LaminSetup | None = None,
            lamin_exclude_params: Sequence[str] = (),
            lamin_exclude_templated: ExcludeTemplated = "secrets",
            **kwargs: Any,
        ) -> None:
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

    return LaminKubernetesDecoratedOperator


def lamin_kubernetes_task(
    python_callable: Callable[..., Any] | None = None,
    multiple_outputs: bool | None = None,
    **kwargs: Any,
):
    """``@task.lamin_kubernetes``: run the function as a LaminDB step in a Kubernetes pod.

    Accepts every ``@task.kubernetes`` argument, plus ``lamin_conn_id`` (Airflow
    connection of type ``lamin``; the pod only gets its instance, not its API key),
    ``lamin_instance`` (instance slug; overrides the connection's), ``lamin_space``
    and ``lamin_branch`` (space and branch of the step run and the records it saves; default to
    the flow run's, if the step is in a ``LaminFlow``; all four templated),
    ``lamin_create_branch`` (create a missing ``lamin_branch`` in ``lamin_space``, else the
    flow run's, else lamindb's default space),
    ``track`` (record the call in LaminDB; with
    ``False`` it runs exactly as under ``@task.kubernetes``), ``connect`` (with ``track=False``,
    still connect the pod to the instance, without recording anything), ``lamin_setup`` (a
    ``LaminSetup`` whose bootstrap code runs in the pod), and ``lamin_exclude_params``
    and ``lamin_exclude_templated`` (arguments not to record, as for ``@task.lamin_virtualenv``).
    The image must have lamindb 2.8.1 or newer installed (the step fails on older versions)
    and credentials for the instance, e.g. ``LAMIN_API_KEY`` from a Kubernetes secret. The
    worker needs no lamindb. Requires
    ``pip install "apache-airflow-providers-lamin[k8s]"``.

    The step needs the ``lamin_default`` connection (or the one named by
    ``lamin_conn_id``) and fails if it is missing. Pass ``lamin_conn_id=None`` to
    use only the pod's own lamindb configuration, together with ``lamin_instance`` to
    pin the instance. The steps are standalone unless created inside a ``LaminFlow`` block, whose
    flow operators run in a virtualenv on the worker and take their own ``lamin_conn_id``.
    """
    reject_auto_flow(kwargs)
    try:
        operator_class = _lamin_kubernetes_decorated_operator_class()
    except ImportError as e:
        raise ImportError(
            "@task.lamin_kubernetes requires apache-airflow-providers-cncf-kubernetes. "
            'Install with: pip install "apache-airflow-providers-lamin[k8s]"'
        ) from e

    # mapped steps aren't initialised when the DAG is parsed; check the [lamin] setup_class here
    if kwargs.get("track", True) or kwargs.get("connect", False):
        resolve_setup(kwargs.get("lamin_setup"))
    return task_decorator_factory(
        python_callable=python_callable,
        multiple_outputs=multiple_outputs,
        decorated_operator_class=operator_class,
        **kwargs,
    )
