"""Example DAGs scheduled on LaminDB changes with event-driven scheduling (asset watchers)."""

from __future__ import annotations

from airflow.sdk import Asset, AssetWatcher, dag, task

from airflow.providers.lamin.triggers.branches import (
    LaminBranchBlockEventTrigger,
    LaminBranchStatusEventTrigger,
)
from airflow.providers.lamin.triggers.records import LaminArtifactEventTrigger, LaminRecordEventTrigger

# --8<-- [start:howto_trigger_lamin_artifact_events]
new_fastqs = Asset(
    "lamin_new_fastqs",
    watchers=[
        AssetWatcher(
            name="lamin_new_fastqs_watcher",
            trigger=LaminArtifactEventTrigger(
                lamin_conn_id="lamin_default",
                key_prefix="raw/",
                suffix=".fastq.gz",
                poll_interval=30,
            ),
        )
    ],
)


@dag(schedule=[new_fastqs], tags=["example", "lamindb"])
def example_lamin_artifact_events():
    @task
    def process_new_fastqs(triggering_asset_events=None):
        # several LaminDB events can be batched into one DAG run
        for event in triggering_asset_events[new_fastqs]:
            payload = event.extra["payload"]
            artifact = payload["record"]
            print(f"New artifact {artifact['key']} ({artifact['uid']}) in {payload['instance']}")

    process_new_fastqs()


# --8<-- [end:howto_trigger_lamin_artifact_events]

example_lamin_artifact_events()

# --8<-- [start:howto_trigger_lamin_record_events]
cell_type_changes = Asset(
    "lamin_cell_type_changes",
    watchers=[
        AssetWatcher(
            name="lamin_cell_type_changes_watcher",
            trigger=LaminRecordEventTrigger(
                "bionty.celltype",
                events=["created", "updated", "deleted"],
                changed_fields=["name", "ontology_id"],
            ),
        )
    ],
)


@dag(schedule=[cell_type_changes], tags=["example", "lamindb"])
def example_lamin_record_events():
    @task
    def sync_cell_types(triggering_asset_events=None):
        for event in triggering_asset_events[cell_type_changes]:
            payload = event.extra["payload"]
            print(payload["event"], payload["record_id"], payload["changed_fields"], payload["previous"])

    sync_cell_types()


# --8<-- [end:howto_trigger_lamin_record_events]

example_lamin_record_events()

# --8<-- [start:howto_trigger_lamin_branch_events]
review_requested = Asset(
    "lamin_review_requested",
    watchers=[
        AssetWatcher(
            name="lamin_review_requested_watcher",
            trigger=LaminBranchStatusEventTrigger(to_status="review"),
        )
    ],
)
branch_comments = Asset(
    "lamin_branch_comments",
    watchers=[
        AssetWatcher(
            name="lamin_branch_comments_watcher",
            trigger=LaminBranchBlockEventTrigger(kinds="comment", branch_name="release-*"),
        )
    ],
)


@dag(schedule=[review_requested], tags=["example", "lamindb"])
def example_lamin_branch_review():
    @task
    def validate_change_request(triggering_asset_events=None):
        for event in triggering_asset_events[review_requested]:
            payload = event.extra["payload"]
            branch = payload["branch"]
            print(f"Validate branch {branch['name']}: {payload['from_status']} -> {payload['to_status']}")

    validate_change_request()


@dag(schedule=[branch_comments], tags=["example", "lamindb"])
def example_lamin_branch_comments():
    @task
    def notify(triggering_asset_events=None):
        for event in triggering_asset_events[branch_comments]:
            payload = event.extra["payload"]
            author = (payload["changed_by"] or {}).get("handle")
            print(f"{author} commented on {payload['branch']['name']}: {payload['block']['content']}")

    notify()


# --8<-- [end:howto_trigger_lamin_branch_events]

example_lamin_branch_review()
example_lamin_branch_comments()
