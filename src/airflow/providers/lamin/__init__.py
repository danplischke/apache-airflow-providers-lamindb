"""Apache Airflow provider for LaminDB.

Records Airflow tasks in LaminDB, optionally grouped into flow runs with ``LaminFlow``, and schedules
DAGs on LaminHub events.
"""

from __future__ import annotations

import importlib.metadata
from typing import Any

import packaging.version

from airflow import __version__ as airflow_version  # type: ignore[attr-defined]

__all__ = [
    "LaminFlow",
    "LaminFlowFinishOperator",
    "LaminFlowInitOperator",
    "__version__",
]

_OPERATORS = ("LaminFlowFinishOperator", "LaminFlowInitOperator")

try:
    __version__ = importlib.metadata.version("apache-airflow-providers-lamin")
except importlib.metadata.PackageNotFoundError:  # imported from a source tree that is not installed
    __version__ = "0.0.0"

if packaging.version.parse(packaging.version.parse(airflow_version).base_version) < packaging.version.parse(
    "3.3.0"
):
    raise RuntimeError(
        f"The package `apache-airflow-providers-lamin:{__version__}` needs Apache Airflow 3.3.0+"
    )


def __getattr__(name: str) -> Any:
    # Lazy: Airflow imports this package for get_provider_info while its own
    # configuration is still initialising, so importing operators here is circular.
    if name in _OPERATORS:
        from airflow.providers.lamin import operators

        return getattr(operators, name)
    if name == "LaminFlow":
        from airflow.providers.lamin import flow

        return flow.LaminFlow
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
