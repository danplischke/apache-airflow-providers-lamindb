from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from airflow.providers.lamin.execution.environment import RemoteLamin

if TYPE_CHECKING:
    from unit.lamin.fakes import FakeHook

INSTANCE_LAMINDB_VERSION = "2.11.0"


@pytest.fixture
def fake_hook_factory(monkeypatch):
    """Patch triggers to use a ``FakeHook``; returns a function that installs one."""

    def install(trigger, hook: FakeHook) -> FakeHook:
        monkeypatch.setattr(trigger, "_get_hook", lambda: hook)
        return hook

    return install


@pytest.fixture
def lamin_connection(monkeypatch):
    """The ``lamin_default`` connection; LaminHub reports lamindb 2.11.0 for its instance."""
    conn = {"conn_type": "lamin", "password": "api-key", "extra": {"instance": "owner/name"}}
    monkeypatch.setenv("AIRFLOW_CONN_LAMIN_DEFAULT", json.dumps(conn))
    monkeypatch.setattr(RemoteLamin, "instance_lamindb_version", lambda self: INSTANCE_LAMINDB_VERSION)
    return conn


@pytest.fixture(autouse=True)
def _fresh_configured_setup():
    """The [lamin] setup_class is read once per process; tests change it through the environment."""
    from airflow.providers.lamin.execution.setup import configured_setup

    configured_setup.cache_clear()
    yield
    configured_setup.cache_clear()
