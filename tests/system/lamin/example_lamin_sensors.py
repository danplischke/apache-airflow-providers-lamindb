"""Example DAG waiting for LaminDB branches, artifacts and runs with deferrable sensors."""

from __future__ import annotations

from airflow.sdk import Param, dag, task

from airflow.providers.lamin.client.filters import F, LaminRegistry, RunField, RunStatus, TransformField
from airflow.providers.lamin.hooks.lamin import LaminHook
from airflow.providers.lamin.sensors.branches import LaminBranchStatusSensor
from airflow.providers.lamin.sensors.records import LaminArtifactSensor, LaminRecordSensor


@dag(
    schedule=None,
    tags=["example", "lamindb"],
    params={"branch": Param("my-branch", type="string"), "key": Param("raw/sample1.fastq.gz", type="string")},
)
def example_lamin_sensors():
    # --8<-- [start:howto_sensor_lamin_branch_status]
    wait_for_merge = LaminBranchStatusSensor(
        task_id="wait_for_merge",
        branch="{{ params.branch }}",
        target_status="merged",
        failure_status="closed",
        deferrable=True,
        poke_interval=60,
    )
    # --8<-- [end:howto_sensor_lamin_branch_status]

    # --8<-- [start:howto_sensor_lamin_artifact]
    wait_for_artifact = LaminArtifactSensor(
        task_id="wait_for_artifact",
        key="{{ params.key }}",
        deferrable=True,
        poke_interval=60,
    )
    # --8<-- [end:howto_sensor_lamin_artifact]

    # --8<-- [start:howto_sensor_lamin_record]
    wait_for_run = LaminRecordSensor(
        task_id="wait_for_run",
        registry=LaminRegistry.RUN,
        # completed runs of the transform (script, notebook, ...) with the key "preprocess.py"
        filter=(F(RunField.TRANSFORM, TransformField.KEY) == "preprocess.py")
        & (F(RunField.STATUS_CODE) == RunStatus.COMPLETED),
        deferrable=True,
        poke_interval=60,
    )
    # --8<-- [end:howto_sensor_lamin_record]

    # --8<-- [start:howto_hook_lamin]
    @task
    def summarize(branch, artifacts, runs):
        hook = LaminHook()
        recent_runs = hook.query_records(
            LaminRegistry.RUN, F(RunField.FINISHED_AT).is_not_null(), order_by=["-started_at"], limit=5
        )
        print(f"Branch {branch['name']} is {branch['status']}; artifact {artifacts[0]['uid']} is ready")
        print(f"Run {runs[0]['uid']} completed; recent runs: {[run['uid'] for run in recent_runs]}")

    # --8<-- [end:howto_hook_lamin]

    summarize(wait_for_merge.output, wait_for_artifact.output, wait_for_run.output)


example_lamin_sensors()
