"""Event-driven sample DAG for `just standalone` with a hosted LaminDB instance.

Only defined if AIRFLOW_CONN_LAMIN_DEFAULT is exported, as the trigger polls LaminHub. Every table
that lamin_showcase saves under airflow-showcase/ runs lamin_showcase_on_table.
"""

from __future__ import annotations

import os

from airflow.sdk import Asset, AssetWatcher, dag, task

from airflow.providers.lamin.client.enums import LaminRegistry
from airflow.providers.lamin.hooks.lamin import LaminHook
from airflow.providers.lamin.triggers.records import LaminArtifactEventTrigger

if "AIRFLOW_CONN_LAMIN_DEFAULT" in os.environ:
    tables = Asset(
        "lamin_showcase_tables",
        watchers=[
            AssetWatcher(
                name="lamin_showcase_tables_watcher",
                trigger=LaminArtifactEventTrigger(key_prefix="airflow-showcase/", poll_interval=15),
            )
        ],
    )

    @dag(schedule=[tables], tags=["lamin"])
    def lamin_showcase_on_table():
        @task
        def describe(triggering_asset_events=None):
            hook = LaminHook()
            for event in triggering_asset_events[tables]:
                artifact = event.extra["payload"]["record"]
                runs = hook.get_records_by_ids(LaminRegistry.RUN, [artifact["run_id"]])
                run = runs.get(artifact["run_id"], {})
                print(f"{artifact['key']} ({artifact['uid']}) was saved by {run.get('entrypoint')}")

        describe()

    lamin_showcase_on_table()
