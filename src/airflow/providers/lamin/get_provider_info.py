from __future__ import annotations

# NOTE! Keep this in sync with ``provider.yaml``. ``tests/unit/lamin/test_get_provider_info.py``
# verifies that both describe the same provider.


def get_provider_info() -> dict[str, object]:
    return {
        "package-name": "apache-airflow-providers-lamin",
        "name": "Lamin",
        "description": "`LaminDB <https://lamin.ai/>`__ lineage for DAG runs and event-driven scheduling "
        "via the LaminHub REST API.\n",
        "integrations": [
            {
                "integration-name": "Lamin",
                "external-doc-url": "https://docs.lamin.ai/",
                "tags": ["service", "software"],
            }
        ],
        "operators": [
            {
                "integration-name": "Lamin",
                "python-modules": ["airflow.providers.lamin.operators.flow"],
            }
        ],
        "hooks": [
            {
                "integration-name": "Lamin",
                "python-modules": ["airflow.providers.lamin.hooks.lamin"],
            }
        ],
        "triggers": [
            {
                "integration-name": "Lamin",
                "python-modules": [
                    "airflow.providers.lamin.triggers.base",
                    "airflow.providers.lamin.triggers.records",
                    "airflow.providers.lamin.triggers.branches",
                ],
            }
        ],
        "sensors": [
            {
                "integration-name": "Lamin",
                "python-modules": [
                    "airflow.providers.lamin.sensors.records",
                    "airflow.providers.lamin.sensors.branches",
                ],
            }
        ],
        "connection-types": [
            {
                "hook-class-name": "airflow.providers.lamin.hooks.lamin.LaminHook",
                "hook-name": "Lamin",
                "connection-type": "lamin",
                "conn-fields": {
                    "instance": {
                        "label": "Instance",
                        "description": "LaminDB instance slug in the form ``owner/name`` "
                        "(for example ``laminlabs/lamindata``).",
                        "schema": {"type": ["string", "null"]},
                    },
                    "cache_dir": {
                        "label": "Cache directory",
                        "description": "Absolute path of a lamindb cache shared by the virtualenv tasks "
                        "(``LAMIN_CACHE_DIR``), e.g. on a shared volume. Empty for lamindb's default.",
                        "schema": {"type": ["string", "null"]},
                    },
                },
                "ui-field-behaviour": {
                    "hidden-fields": ["port", "login", "schema", "extra"],
                    "relabeling": {"host": "LaminHub API URL", "password": "API Key"},
                    "placeholders": {
                        "host": "https://aws.us-east-1.lamin.ai/api",
                        "password": "Lamin API key (leave empty for public instances)",
                        "instance": "owner/name",
                        "cache_dir": "/shared/lamindb-cache",
                    },
                },
            }
        ],
        "task-decorators": [
            {
                "name": "lamin_virtualenv",
                "class-name": ("airflow.providers.lamin.decorators.python_virtualenv.lamin_virtualenv_task"),
            },
            {
                "name": "lamin_kubernetes",
                "class-name": "airflow.providers.lamin.decorators.kubernetes.lamin_kubernetes_task",
            },
        ],
        "config": {
            "lamin": {
                "description": "Settings of the Lamin provider.",
                "options": {
                    "setup_class": {
                        "description": (
                            "Import path of a ``LaminSetup`` subclass that prepares the\n"
                            "virtualenvs and pods of all Lamin tasks: bootstrap code before\n"
                            "lamindb is imported, and environment variables resolved when a task\n"
                            "runs. A ``lamin_setup`` argument, also in a DAG's ``default_args``,\n"
                            "overrides it. Empty for none.\n"
                        ),
                        "version_added": None,
                        "type": "string",
                        "example": "mycompany.airflow.SiteSetup",
                        "default": "",
                    }
                },
            }
        },
    }
