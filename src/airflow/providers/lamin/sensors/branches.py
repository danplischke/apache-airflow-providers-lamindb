from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from pydantic import ValidationError

from airflow.providers.lamin.client.branches import normalize_statuses
from airflow.providers.lamin.exceptions import LaminApiError
from airflow.providers.lamin.hooks.lamin import LaminHook
from airflow.providers.lamin.triggers.branches import (
    LaminBranchStatusSensorTrigger,
    branch_summary,
    evaluate_branch_status,
)
from airflow.providers.lamin.triggers.events import BRANCH_SENSOR_OUTCOME
from airflow.sdk import BaseSensorOperator, PokeReturnValue, conf
from airflow.sdk.exceptions import AirflowException, AirflowFailException

if TYPE_CHECKING:
    from airflow.sdk import Context


class LaminBranchStatusSensor(BaseSensorOperator):
    """
    Wait until a LaminDB branch reaches a status, e.g. until its Change Request is merged.

    Returns the branch (with its ``status``), which is pushed to XCom. Fails without retries if the
    branch reaches one of the ``failure_status`` statuses (by default, when the Change Request is
    closed without merging). Network errors, rate limiting and LaminHub server errors don't end the
    wait; the sensor checks again later.

    For more information on how to use this sensor, take a look at the
    [guide](https://danplischke.github.io/apache-airflow-providers-lamin/sensors/#laminbranchstatussensor).

    :param branch: Branch name or id.
    :param target_status: Status (or statuses) to wait for, any of ``standalone``, ``draft``,
        ``review``, ``merged`` and ``closed``.
    :param failure_status: Status (or statuses) that fail the sensor.
    :param lamin_conn_id: Airflow connection of type ``lamin``.
    :param instance: LaminDB instance ``owner/name``; overrides the connection's instance.
    :param deferrable: Wait in the triggerer instead of occupying a worker slot.
    """

    template_fields: Sequence[str] = ("branch", "instance", "lamin_conn_id")

    def __init__(
        self,
        *,
        branch: str | int,
        target_status: str | Sequence[str] = "merged",
        failure_status: str | Sequence[str] = ("closed",),
        lamin_conn_id: str | None = LaminHook.default_conn_name,
        instance: str | None = None,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.branch = branch
        self.target_status = normalize_statuses(target_status, name="target_status") or []
        self.failure_status = normalize_statuses(failure_status, name="failure_status") or []
        if not self.target_status:
            raise ValueError("target_status must not be empty")
        if overlap := set(self.target_status) & set(self.failure_status):
            raise ValueError(f"Statuses {sorted(overlap)} are both target and failure statuses")
        self.lamin_conn_id = lamin_conn_id
        self.instance = instance
        self.deferrable = deferrable

    @property
    def hook(self) -> LaminHook:
        return LaminHook(lamin_conn_id=self.lamin_conn_id, instance=self.instance)

    def poke(self, context: Context) -> PokeReturnValue:
        hook = self.hook
        try:
            branch = hook.get_branch(self.branch)
        except LaminApiError as err:
            if not err.transient:
                raise
            self.log.warning("LaminHub is unavailable, checking again later: %s", err)
            return PokeReturnValue(is_done=False)
        finally:
            hook.close()
        if branch is None:
            self.log.info("Branch %r does not exist (yet)", self.branch)
            return PokeReturnValue(is_done=False)
        summary = branch_summary(branch)
        outcome = evaluate_branch_status(branch, self.target_status, self.failure_status)
        if outcome == "failure":
            raise AirflowFailException(f"Branch {self.branch!r} has status {summary.status!r}")
        if outcome == "success":
            return PokeReturnValue(is_done=True, xcom_value=summary.model_dump())
        self.log.info("Branch %r has status %r", self.branch, summary.status)
        return PokeReturnValue(is_done=False)

    def execute(self, context: Context) -> Any:
        if not self.deferrable:
            return super().execute(context)
        result = self.poke(context)
        if result.is_done:
            return result.xcom_value
        self.defer(
            trigger=LaminBranchStatusSensorTrigger(
                branch=self.branch,
                target_status=self.target_status,
                failure_status=self.failure_status,
                lamin_conn_id=self.lamin_conn_id,
                instance=self.instance,
                poll_interval=self.poke_interval,
            ),
            method_name="execute_complete",
            timeout=timedelta(seconds=self.timeout),
        )

    def execute_complete(self, context: Context, event: dict[str, Any]) -> Any:
        try:
            outcome = BRANCH_SENSOR_OUTCOME.validate_python(event)
        except ValidationError:
            raise AirflowException("Invalid LaminDB sensor event.") from None
        if outcome.status == "success":
            return outcome.branch.model_dump(exclude_unset=True)
        if outcome.status == "failure":
            raise AirflowFailException(outcome.message)
        raise AirflowException(outcome.message)
