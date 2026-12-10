"""Where the event triggers keep the id of the last processed database write.

Pass a trigger ``cursor_store=AssetCursorStore()`` (the default) to keep it in the watched asset's
Airflow asset state store, or ``cursor_store=RecordCursorStore()`` to keep it in a record of a
LaminDB instance (the watched instance by default, or another instance via ``instance`` /
``lamindb_conn_id``).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields
from typing import Any, ClassVar, Protocol

from pydantic import ValidationError

from airflow.providers.lamindb.client.branches import SPECIAL_BRANCH_IDS
from airflow.providers.lamindb.client.enums import SpaceField
from airflow.providers.lamindb.client.filters import And, F
from airflow.providers.lamindb.exceptions import LaminDBApiError
from airflow.providers.lamindb.hooks.lamindb import LaminDBHook
from airflow.providers.lamindb.triggers.events import CursorValue

log = logging.getLogger(__name__)

DEFAULT_COMMIT_DELAY = 5.0
"""Default minimum seconds between yielding events and committing the cursor past them."""
CURSOR_REFERENCE_TYPE = "airflow_trigger_cursor"
"""Default ``reference_type`` of the LaminDB records that hold cursors, and of their record type."""
CURSOR_RECORD_TYPE_NAME = "Airflow trigger cursors"
"""Default name of the record type that groups the cursor records in LaminDB."""


class CursorBackend(Protocol):
    """Loads and saves one trigger's cursor while it runs."""

    @property
    def is_persistent(self) -> bool: ...

    async def load(self, instance_id: str) -> int | None: ...

    async def save(self, cursor: int, instance_id: str) -> None: ...

    async def aclose(self) -> None: ...


@dataclass(frozen=True, kw_only=True)
class CursorStore:
    """Where and how an event trigger keeps its cursor; use a subclass.

    :param commit_delay: Minimum seconds between yielding events and committing the cursor past them,
        which gives Airflow time to persist the events. Longer delays save less often, but redeliver
        more events after a crash.
    """

    store_type: ClassVar[str]
    _types: ClassVar[dict[str, type[CursorStore]]] = {}

    commit_delay: float = DEFAULT_COMMIT_DELAY

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        CursorStore._types[cls.store_type] = cls

    def __post_init__(self) -> None:
        if self.commit_delay < 0:
            raise ValueError("commit_delay must not be negative")

    @classmethod
    def coerce(cls, value: CursorStore | Mapping[str, Any] | None) -> CursorStore:
        """Accept a store, its ``serialize`` form (as in serialized trigger kwargs) or None."""
        if value is None:
            return AssetCursorStore()
        if isinstance(value, CursorStore):
            return value
        if not isinstance(value, Mapping):
            raise TypeError(f"cursor_store must be a CursorStore, e.g. RecordCursorStore(), got {value!r}")
        settings = dict(value)
        store_type = CursorStore._types.get(settings.pop("type", None))
        if store_type is None:
            raise ValueError(f"cursor_store type must be one of {sorted(CursorStore._types)}, got {value!r}")
        unknown = set(settings) - {f.name for f in fields(store_type)}
        if unknown:
            raise ValueError(f"Unknown {store_type.__name__} settings: {sorted(unknown)}")
        return store_type(**settings)

    def serialize(self) -> dict[str, Any]:
        return {"type": self.store_type, **asdict(self)}

    def open(self, *, hook: LaminDBHook, asset_state_store: Any, key: str, description: str) -> CursorBackend:
        """The backend that loads and saves the cursor under ``key`` while the trigger runs."""
        raise NotImplementedError


@dataclass(frozen=True, kw_only=True)
class AssetCursorStore(CursorStore):
    """Keep the cursor in the asset state store of the [`AssetWatcher`][airflow.sdk.AssetWatcher]'s assets.

    The cursor lives in Airflow's metadata database next to the asset events. A trigger outside an
    ``AssetWatcher`` has no asset state store and keeps its cursor in memory only.
    """

    store_type: ClassVar[str] = "asset"

    def open(self, *, hook: LaminDBHook, asset_state_store: Any, key: str, description: str) -> CursorBackend:
        return _AssetCursor(asset_state_store, key)


@dataclass(frozen=True, kw_only=True)
class RecordCursorStore(CursorStore):
    """Keep the cursor in a LaminDB record; needs write access to the target instance.

    By default the cursor is stored in the watched instance itself; pass ``instance`` and/or
    ``lamindb_conn_id`` to keep cursors in another LaminDB instance (for example a dedicated
    operations instance so watched instances only need read access).

    The defaults keep each trigger's cursor in its own ``core.record`` on ``main``, grouped under the
    record type ``Airflow trigger cursors``. The record and its type are created on the first save.
    Deleting the record resets the cursor when the trigger restarts; a running trigger creates the
    record again on its next save.

    :param instance: LaminDB instance ``owner/name`` where cursor records are stored; ``None``
        uses the watched instance (or the instance configured on ``lamindb_conn_id`` when a
        separate connection is specified).
    :param lamindb_conn_id: Airflow connection of type ``lamindb`` used to write cursor records;
        ``None`` reuses the trigger's connection.
    :param registry: Registry of the cursor records. It needs the fields ``name``, ``branch``,
        ``space`` and ``field``, plus ``reference_type`` and ``type``/``is_type`` unless those are
        disabled below.
    :param field: JSON field that holds the cursor, ``{"dbwrite_id": ..., "instance_id": ...}``.
    :param record_type: Name of the record type (``is_type=True``) that groups the cursor records;
        ``None`` for no type, for registries without types.
    :param reference_type: Marker in ``reference_type`` that identifies cursor records, so that
        record triggers on ``registry`` can skip them; ``None`` for no marker. Then such triggers
        report the cursor records like any other record. A record trigger watching ``registry``
        on the same instance needs a marker, so it rejects ``None``.
    :param branch: Branch (name or id) of the cursor records and their type.
    :param space: Space (name or id) of the cursor records and their type, e.g. a restricted space
        that only the Airflow API key can write to; ``None`` for LaminHub's default space.
    :param name: Name of the cursor record; ``None`` for the trigger's ``state_key``. A fixed name
        must be unique per trigger, or triggers overwrite each other's cursors.
    :param description: Description of the cursor record; ``None`` to describe the trigger.
    :param commit_delay: See [`CursorStore`][].
    """

    store_type: ClassVar[str] = "record"

    instance: str | None = None
    lamindb_conn_id: str | None = None
    registry: str = "core.record"
    field: str = "extra_data"
    record_type: str | None = CURSOR_RECORD_TYPE_NAME
    reference_type: str | None = CURSOR_REFERENCE_TYPE
    branch: str | int = "main"
    space: str | int | None = None
    name: str | None = None
    description: str | None = None

    def open(self, *, hook: LaminDBHook, asset_state_store: Any, key: str, description: str) -> CursorBackend:
        if self.instance is None and self.lamindb_conn_id is None:
            return _RecordCursor(hook, self, key, description, owns_hook=False)
        cursor_hook = LaminDBHook(
            lamindb_conn_id=(
                self.lamindb_conn_id if self.lamindb_conn_id is not None else hook.lamindb_conn_id
            ),
            instance=self.instance,
            timeout=hook.timeout,
            retries=hook.retries,
            retry_backoff=hook.retry_backoff,
        )
        return _RecordCursor(cursor_hook, self, key, description, owns_hook=True)


def _cursor_value(cursor: int, instance_id: str) -> dict[str, Any]:
    return CursorValue(dbwrite_id=cursor, instance_id=instance_id).model_dump()


def _parse_cursor(value: Any, instance_id: str) -> int | None:
    """The cursor in a stored value, or None if it is invalid or belongs to another instance."""
    if value is None:
        return None
    try:
        parsed = CursorValue.model_validate(value)
    except ValidationError:
        log.warning("Ignoring invalid LaminDB trigger cursor; restarting from the current write-log position")
        return None
    return parsed.dbwrite_id if parsed.instance_id == instance_id else None


def is_cursor_record(
    record: Mapping[str, Any] | None, reference_type: str | None = CURSOR_REFERENCE_TYPE
) -> bool:
    """Whether a row holds trigger cursors (or is their record type), by its ``reference_type`` marker."""
    return (
        reference_type is not None and record is not None and record.get("reference_type") == reference_type
    )


def _state_accessors(store: Any) -> list[Any]:
    """Return one accessor per watched asset from an ``AssetStateStoreAccessors`` (or a single accessor).

    Airflow has no public API that lists the accessors of several watched assets, so this reads
    ``_by_name``/``_by_uri``; ``test_cursors.py`` checks them against the installed Airflow.
    """
    if store is None:
        return []
    by_name = getattr(store, "_by_name", None)
    by_uri = getattr(store, "_by_uri", None)
    if isinstance(by_name, dict) and isinstance(by_uri, dict):
        return [*by_name.values(), *by_uri.values()]
    if callable(getattr(store, "aget", None)) and callable(getattr(store, "aset", None)):
        return [store]
    log.warning(
        "Unsupported asset state store %s; the cursor is kept in memory only", type(store).__qualname__
    )
    return []


class _AssetCursor:
    """The cursor in the asset state store of every watched asset, or in memory without one."""

    def __init__(self, store: Any, key: str) -> None:
        self.key = key
        self._accessors = _state_accessors(store)

    @property
    def is_persistent(self) -> bool:
        return bool(self._accessors)

    async def load(self, instance_id: str) -> int | None:
        cursors = [
            cursor
            for accessor in self._accessors
            if (cursor := _parse_cursor(await accessor.aget(self.key, None), instance_id)) is not None
        ]
        # with several watched assets, resume from the oldest cursor (at-least-once)
        return min(cursors) if cursors else None

    async def save(self, cursor: int, instance_id: str) -> None:
        value = _cursor_value(cursor, instance_id)
        for accessor in self._accessors:
            await accessor.aset(self.key, value.copy())

    async def aclose(self) -> None:
        return None


class _RecordCursor:
    """The cursor in a LaminDB record, as configured by [`RecordCursorStore`][]."""

    is_persistent = True

    def __init__(
        self,
        hook: LaminDBHook,
        settings: RecordCursorStore,
        key: str,
        description: str,
        *,
        owns_hook: bool = False,
    ) -> None:
        self.hook = hook
        self.settings = settings
        self.name = settings.name or key
        self.description = settings.description or description
        self._owns_hook = owns_hook
        self._uid: str | None = None
        self._scope: dict[str, int] | None = None

    async def aclose(self) -> None:
        if self._owns_hook:
            await self.hook.aclose()

    async def _get_scope(self) -> dict[str, int]:
        """The branch and space ids of the cursor records, resolved once."""
        if self._scope is None:
            scope = {"branch_id": await resolve_branch_id(self.hook, self.settings.branch)}
            if self.settings.space is not None:
                scope["space_id"] = await resolve_space_id(self.hook, self.settings.space)
            self._scope = scope
        return self._scope

    def _marker(self, *, is_type: bool) -> dict[str, Any]:
        """The fields that tell cursor records (and their type) apart from other records."""
        marker: dict[str, Any] = {}
        if self.settings.reference_type is not None:
            marker["reference_type"] = self.settings.reference_type
        if self.settings.record_type is not None:
            marker["is_type"] = is_type
        return marker

    async def _find(self, *, name: str, is_type: bool) -> dict[str, Any] | None:
        conditions = {"name": name, **self._marker(is_type=is_type), **await self._get_scope()}
        rows = await self.hook.aquery_records(
            self.settings.registry,
            And(*(F(key).eq(value) for key, value in conditions.items())),
            order_by=["id"],
            limit=1,
        )
        return rows[0] if rows else None

    async def _insert(self, record: dict[str, Any], *, is_type: bool) -> dict[str, Any]:
        values = {**record, **self._marker(is_type=is_type), **await self._get_scope()}
        rows = await self.hook.ainsert_records(self.settings.registry, [values])
        if rows and rows[0].get("uid") and rows[0].get("id") is not None:
            return rows[0]
        # LaminHub returned no row: look the record up again
        found = await self._find(name=record["name"], is_type=is_type)
        if found is None:
            raise RuntimeError(f"Created the LaminDB record {record['name']!r}, but can't find it")
        return found

    async def _record_type_id(self, record_type: str) -> int:
        found = await self._find(name=record_type, is_type=True)
        if found is None:
            found = await self._insert(
                {
                    "name": record_type,
                    "description": "Cursors of Airflow triggers watching LaminDB database writes.",
                },
                is_type=True,
            )
        return int(found["id"])

    def _parse(self, record: Mapping[str, Any], instance_id: str) -> int | None:
        value = record.get(self.settings.field)
        if isinstance(value, str):  # JSON fields may come back encoded
            try:
                value = json.loads(value)
            except ValueError:
                log.warning("Ignoring invalid JSON in the LaminDB trigger cursor record")
                return None
        return _parse_cursor(value, instance_id)

    async def load(self, instance_id: str) -> int | None:
        record = await self._find(name=self.name, is_type=False)
        if record is None:
            return None
        self._uid = record["uid"]
        return self._parse(record, instance_id)

    async def save(self, cursor: int, instance_id: str) -> None:
        values = {self.settings.field: _cursor_value(cursor, instance_id)}
        if self._uid is None and (record := await self._find(name=self.name, is_type=False)) is not None:
            self._uid = record["uid"]
        if self._uid is not None:
            try:
                await self.hook.aupdate_record(self.settings.registry, self._uid, values)
                return
            except LaminDBApiError as err:
                if err.http_status_code != 404:
                    raise
                log.warning("The cursor record %s was deleted; creating it again", self._uid)
                self._uid = None
        record = {"name": self.name, "description": self.description, **values}
        if self.settings.record_type is not None:
            record["type_id"] = await self._record_type_id(self.settings.record_type)
        self._uid = (await self._insert(record, is_type=False))["uid"]


async def resolve_branch_id(hook: LaminDBHook, branch: str | int) -> int:
    """Resolve a branch name (or id) to its id."""
    if isinstance(branch, int):
        return branch
    if branch in SPECIAL_BRANCH_IDS:
        return SPECIAL_BRANCH_IDS[branch]
    record = await hook.aget_branch(branch)
    if record is None:
        raise ValueError(f"Branch {branch!r} does not exist on {hook.instance_slug or 'the instance'}")
    if record.id is None:
        raise LaminDBApiError(f"LaminHub returned branch {branch!r} without an id")
    return record.id


async def resolve_space_id(hook: LaminDBHook, space: str | int) -> int:
    """Resolve a space name (or id) to its id."""
    if isinstance(space, int):
        return space
    rows = await hook.aquery_records("core.space", F(SpaceField.NAME).eq(space), limit=1)
    if not rows:
        raise ValueError(f"Space {space!r} does not exist on {hook.instance_slug or 'the instance'}")
    return int(rows[0]["id"])
