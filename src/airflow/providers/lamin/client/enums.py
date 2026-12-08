"""
Enums for building LaminHub REST filters: registries, filter operators, registry fields and values.

The field enums reflect the core registries of LaminDB 2.11. Use them with
[`F`][airflow.providers.lamin.client.filters.F], for example ``F(ArtifactField.KEY) == "raw/a.csv"``.
Plain strings work for every field, including fields of other schema modules such as ``bionty``.
"""

from __future__ import annotations

from collections.abc import Iterable
from enum import Enum, IntEnum
from typing import Any


def plain_value(value: Any) -> Any:
    """Return the value of enum members, e.g. ``"core.run"`` for ``LaminRegistry.RUN``."""
    return value.value if isinstance(value, Enum) else value


class _StrEnum(str, Enum):
    """A ``str`` enum that formats as its value (like [`enum.StrEnum`][], which needs Python 3.11)."""

    def __str__(self) -> str:
        return str(self.value)


class LaminRegistry(_StrEnum):
    """Registries (``module.model``) to pass as ``registry`` to sensors, triggers and the hook."""

    ARTIFACT = "core.artifact"
    COLLECTION = "core.collection"
    RUN = "core.run"
    TRANSFORM = "core.transform"
    RECORD = "core.record"
    ULABEL = "core.ulabel"
    FEATURE = "core.feature"
    SCHEMA = "core.schema"
    PROJECT = "core.project"
    REFERENCE = "core.reference"
    STORAGE = "core.storage"
    BRANCH = "core.branch"
    SPACE = "core.space"
    USER = "core.user"
    # registries of the bionty schema module
    BIONTY_CELL_LINE = "bionty.cellline"
    BIONTY_CELL_MARKER = "bionty.cellmarker"
    BIONTY_CELL_TYPE = "bionty.celltype"
    BIONTY_DEVELOPMENTAL_STAGE = "bionty.developmentalstage"
    BIONTY_DISEASE = "bionty.disease"
    BIONTY_ETHNICITY = "bionty.ethnicity"
    BIONTY_EXPERIMENTAL_FACTOR = "bionty.experimentalfactor"
    BIONTY_GENE = "bionty.gene"
    BIONTY_ORGANISM = "bionty.organism"
    BIONTY_PATHWAY = "bionty.pathway"
    BIONTY_PHENOTYPE = "bionty.phenotype"
    BIONTY_PROTEIN = "bionty.protein"
    BIONTY_SOURCE = "bionty.source"
    BIONTY_TISSUE = "bionty.tissue"


class FilterOperator(_StrEnum):
    """Operators of LaminHub REST filters, see https://docs.lamin.ai/rest."""

    EQ = "eq"
    """Equal to the value."""
    NE = "ne"
    """Distinct from the value, including ``null`` on SQL columns."""
    GT = "gt"
    """Greater than the value (a string or number)."""
    GTE = "gte"
    """Greater than or equal to the value (a string or number)."""
    LT = "lt"
    """Less than the value (a string or number)."""
    LTE = "lte"
    """Less than or equal to the value (a string or number)."""
    IN = "in"
    """Equal to any of the listed values; an empty list matches nothing."""
    NOT_IN = "notin"
    """Equal to none of the listed values."""
    IS_NULL = "isnull"
    """``True`` selects ``null`` values, ``False`` selects non-null values."""
    STARTSWITH = "startswith"
    """Case-sensitive prefix."""
    ENDSWITH = "endswith"
    """Case-sensitive suffix."""
    CONTAINS = "contains"
    """Case-sensitive substring of strings, or element of JSON arrays."""
    COUNT_EQ = "count_eq"
    """Number of related records equals the value."""
    COUNT_NE = "count_ne"
    """Number of related records differs from the value."""
    COUNT_GT = "count_gt"
    """Number of related records is greater than the value."""
    COUNT_GTE = "count_gte"
    """Number of related records is at least the value."""
    COUNT_LT = "count_lt"
    """Number of related records is less than the value."""
    COUNT_LTE = "count_lte"
    """Number of related records is at most the value."""

    @property
    def is_count(self) -> bool:
        """Whether the operator compares the number of related records."""
        return self.value.startswith("count_")


class ArtifactKind(_StrEnum):
    """Values of [`ArtifactField.KIND`][]."""

    DATASET = "dataset"
    MODEL = "model"
    PLAN = "plan"
    LAMINDB_RUN = "__lamindb_run__"
    """Created by LaminDB for runs (logs, reports, environments)."""
    LAMINDB_CONFIG = "__lamindb_config__"
    """Created by LaminDB for configurations."""


INTERNAL_ARTIFACT_KINDS: tuple[str, ...] = (ArtifactKind.LAMINDB_RUN.value, ArtifactKind.LAMINDB_CONFIG.value)
"""Artifact kinds LaminDB uses internally (run logs, environments, configs)."""


class TransformKind(_StrEnum):
    """Values of [`TransformField.KIND`][]."""

    PIPELINE = "pipeline"
    NOTEBOOK = "notebook"
    SCRIPT = "script"
    FUNCTION = "function"


class RunStatus(IntEnum):
    """Run statuses, as the codes stored in [`RunField.STATUS_CODE`][]."""

    SCHEDULED = -3
    RESTARTED = -2
    STARTED = -1
    COMPLETED = 0
    ERRORED = 1
    ABORTED = 2


class RegistryField(_StrEnum):
    """
    Base class of the registry field enums.

    Members that are relations know the registry they point to ([`related`][]), so that
    [`F`][airflow.providers.lamin.client.filters.F] can follow them, for example
    ``F(ArtifactField.CREATED_BY, UserField.HANDLE)``. Foreign keys (``..._ID`` members) hold the id of
    the related record and can be compared directly.
    """

    related: LaminRegistry | None

    def __new__(cls, value: str, related: LaminRegistry | None = None) -> RegistryField:
        member = str.__new__(cls, value)
        member._value_ = value
        member.related = related
        return member


class ArtifactField(RegistryField):
    """Fields of ``core.artifact`` ([`LaminRegistry.ARTIFACT`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    EXTRA_DATA = "extra_data"
    HASH = "hash"
    IS_LATEST = "is_latest"
    IS_LOCKED = "is_locked"
    KEY = "key"
    KIND = "kind"
    N_FILES = "n_files"
    N_OBSERVATIONS = "n_observations"
    OTYPE = "otype"
    SIZE = "size"
    SUFFIX = "suffix"
    UPDATED_AT = "updated_at"
    VERSION_TAG = "version_tag"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SCHEMA_ID = "schema_id"
    SPACE_ID = "space_id"
    STORAGE_ID = "storage_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SCHEMA = "schema", LaminRegistry.SCHEMA
    SPACE = "space", LaminRegistry.SPACE
    STORAGE = "storage", LaminRegistry.STORAGE
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    COLLECTIONS = "collections", LaminRegistry.COLLECTION
    INPUT_OF_RUNS = "input_of_runs", LaminRegistry.RUN
    LINKED_BY_ARTIFACTS = "linked_by_artifacts", LaminRegistry.ARTIFACT
    LINKED_BY_RUNS = "linked_by_runs", LaminRegistry.RUN
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PROJECTS = "projects", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    RECREATING_RUNS = "recreating_runs", LaminRegistry.RUN
    REFERENCES = "references", LaminRegistry.REFERENCE
    RUNS = "runs", LaminRegistry.RUN
    SCHEMAS = "schemas", LaminRegistry.SCHEMA
    ULABELS = "ulabels", LaminRegistry.ULABEL
    USERS = "users", LaminRegistry.USER


class CollectionField(RegistryField):
    """Fields of ``core.collection`` ([`LaminRegistry.COLLECTION`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    HASH = "hash"
    IS_LATEST = "is_latest"
    IS_LOCKED = "is_locked"
    KEY = "key"
    REFERENCE = "reference"
    REFERENCE_TYPE = "reference_type"
    UPDATED_AT = "updated_at"
    VERSION_TAG = "version_tag"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    META_ARTIFACT_ID = "meta_artifact_id"
    RUN_ID = "run_id"
    SCHEMA_ID = "schema_id"
    SPACE_ID = "space_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    META_ARTIFACT = "meta_artifact", LaminRegistry.ARTIFACT
    RUN = "run", LaminRegistry.RUN
    SCHEMA = "schema", LaminRegistry.SCHEMA
    SPACE = "space", LaminRegistry.SPACE
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    INPUT_OF_RUNS = "input_of_runs", LaminRegistry.RUN
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PROJECTS = "projects", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    RECREATING_RUNS = "recreating_runs", LaminRegistry.RUN
    REFERENCES = "references", LaminRegistry.REFERENCE
    ULABELS = "ulabels", LaminRegistry.ULABEL


class RunField(RegistryField):
    """Fields of ``core.run`` ([`LaminRegistry.RUN`][])."""

    ID = "id"
    UID = "uid"
    CLI_ARGS = "cli_args"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    ENTRYPOINT = "entrypoint"
    EXTRA_DATA = "extra_data"
    FINISHED_AT = "finished_at"
    IS_LOCKED = "is_locked"
    NAME = "name"
    PARAMS = "params"
    REFERENCE = "reference"
    REFERENCE_TYPE = "reference_type"
    STARTED_AT = "started_at"
    STATUS_CODE = "_status_code"
    """The run status as a code, compare it with [`RunStatus`][]."""
    UPDATED_AT = "updated_at"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    ENVIRONMENT_ID = "environment_id"
    INITIATED_BY_RUN_ID = "initiated_by_run_id"
    PLAN_ID = "plan_id"
    REPORT_ID = "report_id"
    SPACE_ID = "space_id"
    TRANSFORM_ID = "transform_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    ENVIRONMENT = "environment", LaminRegistry.ARTIFACT
    INITIATED_BY_RUN = "initiated_by_run", LaminRegistry.RUN
    PLAN = "plan", LaminRegistry.ARTIFACT
    REPORT = "report", LaminRegistry.ARTIFACT
    SPACE = "space", LaminRegistry.SPACE
    TRANSFORM = "transform", LaminRegistry.TRANSFORM
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    INPUT_ARTIFACTS = "input_artifacts", LaminRegistry.ARTIFACT
    INPUT_COLLECTIONS = "input_collections", LaminRegistry.COLLECTION
    INPUT_RECORDS = "input_records", LaminRegistry.RECORD
    LINKED_ARTIFACTS = "linked_artifacts", LaminRegistry.ARTIFACT
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    OUTPUT_ARTIFACTS = "output_artifacts", LaminRegistry.ARTIFACT
    OUTPUT_COLLECTIONS = "output_collections", LaminRegistry.COLLECTION
    OUTPUT_RECORDS = "output_records", LaminRegistry.RECORD
    OUTPUT_TRANSFORMS = "output_transforms", LaminRegistry.TRANSFORM
    PROJECTS = "projects", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    RECREATED_ARTIFACTS = "recreated_artifacts", LaminRegistry.ARTIFACT
    RECREATED_COLLECTIONS = "recreated_collections", LaminRegistry.COLLECTION
    ULABELS = "ulabels", LaminRegistry.ULABEL


class TransformField(RegistryField):
    """Fields of ``core.transform`` ([`LaminRegistry.TRANSFORM`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    HASH = "hash"
    IS_LATEST = "is_latest"
    IS_LOCKED = "is_locked"
    KEY = "key"
    KIND = "kind"
    REFERENCE = "reference"
    REFERENCE_TYPE = "reference_type"
    SOURCE_CODE = "source_code"
    UPDATED_AT = "updated_at"
    VERSION_TAG = "version_tag"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    ENVIRONMENT_ID = "environment_id"
    PLAN_ID = "plan_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    ENVIRONMENT = "environment", LaminRegistry.ARTIFACT
    PLAN = "plan", LaminRegistry.ARTIFACT
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    # relations to many records
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PREDECESSORS = "predecessors", LaminRegistry.TRANSFORM
    PROJECTS = "projects", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    REFERENCES = "references", LaminRegistry.REFERENCE
    RUNS = "runs", LaminRegistry.RUN
    SUCCESSORS = "successors", LaminRegistry.TRANSFORM
    ULABELS = "ulabels", LaminRegistry.ULABEL


class RecordField(RegistryField):
    """Fields of ``core.record`` ([`LaminRegistry.RECORD`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    EXTRA_DATA = "extra_data"
    IS_LOCKED = "is_locked"
    IS_TYPE = "is_type"
    NAME = "name"
    REFERENCE = "reference"
    REFERENCE_TYPE = "reference_type"
    UPDATED_AT = "updated_at"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SCHEMA_ID = "schema_id"
    SPACE_ID = "space_id"
    TYPE_ID = "type_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SCHEMA = "schema", LaminRegistry.SCHEMA
    SPACE = "space", LaminRegistry.SPACE
    TYPE = "type", LaminRegistry.RECORD
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    CHILDREN = "children", LaminRegistry.RECORD
    COLLECTIONS = "collections", LaminRegistry.COLLECTION
    INPUT_OF_RUNS = "input_of_runs", LaminRegistry.RUN
    LINKED_ARTIFACTS = "linked_artifacts", LaminRegistry.ARTIFACT
    LINKED_COLLECTIONS = "linked_collections", LaminRegistry.COLLECTION
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    LINKED_PROJECTS = "linked_projects", LaminRegistry.PROJECT
    LINKED_RECORDS = "linked_records", LaminRegistry.RECORD
    LINKED_REFERENCES = "linked_references", LaminRegistry.REFERENCE
    LINKED_RUNS = "linked_runs", LaminRegistry.RUN
    LINKED_TRANSFORMS = "linked_transforms", LaminRegistry.TRANSFORM
    LINKED_ULABELS = "linked_ulabels", LaminRegistry.ULABEL
    LINKED_USERS = "linked_users", LaminRegistry.USER
    PARENTS = "parents", LaminRegistry.RECORD
    PROJECTS = "projects", LaminRegistry.PROJECT
    REFERENCES = "references", LaminRegistry.REFERENCE
    RUNS = "runs", LaminRegistry.RUN
    TRANSFORMS = "transforms", LaminRegistry.TRANSFORM


class ULabelField(RegistryField):
    """Fields of ``core.ulabel`` ([`LaminRegistry.ULABEL`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    IS_LOCKED = "is_locked"
    IS_TYPE = "is_type"
    NAME = "name"
    REFERENCE = "reference"
    REFERENCE_TYPE = "reference_type"
    UPDATED_AT = "updated_at"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    TYPE_ID = "type_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    TYPE = "type", LaminRegistry.ULABEL
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    BRANCHES = "branches", LaminRegistry.BRANCH
    CHILDREN = "children", LaminRegistry.ULABEL
    COLLECTIONS = "collections", LaminRegistry.COLLECTION
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PARENTS = "parents", LaminRegistry.ULABEL
    PROJECTS = "projects", LaminRegistry.PROJECT
    RUNS = "runs", LaminRegistry.RUN
    TRANSFORMS = "transforms", LaminRegistry.TRANSFORM


class FeatureField(RegistryField):
    """Fields of ``core.feature`` ([`LaminRegistry.FEATURE`][])."""

    ID = "id"
    UID = "uid"
    ARRAY_RANK = "array_rank"
    ARRAY_SHAPE = "array_shape"
    ARRAY_SIZE = "array_size"
    COERCE = "coerce"
    CREATED_AT = "created_at"
    DEFAULT_VALUE = "default_value"
    DESCRIPTION = "description"
    IS_LOCKED = "is_locked"
    IS_TYPE = "is_type"
    NAME = "name"
    NULLABLE = "nullable"
    SYNONYMS = "synonyms"
    UNIT = "unit"
    UPDATED_AT = "updated_at"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    TYPE_ID = "type_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    TYPE = "type", LaminRegistry.FEATURE
    # relations to many records
    PROJECTS = "projects", LaminRegistry.PROJECT
    SCHEMAS = "schemas", LaminRegistry.SCHEMA


class SchemaField(RegistryField):
    """Fields of ``core.schema`` ([`LaminRegistry.SCHEMA`][])."""

    ID = "id"
    UID = "uid"
    COERCE = "coerce"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    FLEXIBLE = "flexible"
    HASH = "hash"
    IS_LOCKED = "is_locked"
    IS_TYPE = "is_type"
    ITYPE = "itype"
    MAXIMAL_SET = "maximal_set"
    MINIMAL_SET = "minimal_set"
    N_MEMBERS = "n_members"
    NAME = "name"
    ORDERED_SET = "ordered_set"
    OTYPE = "otype"
    SUFFIX = "suffix"
    UPDATED_AT = "updated_at"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    TYPE_ID = "type_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    TYPE = "type", LaminRegistry.SCHEMA
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    COMPONENTS = "components", LaminRegistry.SCHEMA
    COMPOSITES = "composites", LaminRegistry.SCHEMA
    FEATURES = "features", LaminRegistry.FEATURE
    PROJECTS = "projects", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    VALIDATED_ARTIFACTS = "validated_artifacts", LaminRegistry.ARTIFACT
    VALIDATED_COLLECTIONS = "validated_collections", LaminRegistry.COLLECTION


class ProjectField(RegistryField):
    """Fields of ``core.project`` ([`LaminRegistry.PROJECT`][])."""

    ID = "id"
    UID = "uid"
    ABBR = "abbr"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    END_DATE = "end_date"
    IS_LOCKED = "is_locked"
    IS_TYPE = "is_type"
    NAME = "name"
    START_DATE = "start_date"
    UPDATED_AT = "updated_at"
    URL = "url"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    TYPE_ID = "type_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    TYPE = "type", LaminRegistry.PROJECT
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    BRANCHES = "branches", LaminRegistry.BRANCH
    CHILDREN = "children", LaminRegistry.PROJECT
    COLLECTIONS = "collections", LaminRegistry.COLLECTION
    FEATURES = "features", LaminRegistry.FEATURE
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PARENTS = "parents", LaminRegistry.PROJECT
    PREDECESSORS = "predecessors", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    REFERENCES = "references", LaminRegistry.REFERENCE
    RUNS = "runs", LaminRegistry.RUN
    SCHEMAS = "schemas", LaminRegistry.SCHEMA
    SUCCESSORS = "successors", LaminRegistry.PROJECT
    TRANSFORMS = "transforms", LaminRegistry.TRANSFORM
    ULABELS = "ulabels", LaminRegistry.ULABEL
    USERS = "users", LaminRegistry.USER


class ReferenceField(RegistryField):
    """Fields of ``core.reference`` ([`LaminRegistry.REFERENCE`][])."""

    ID = "id"
    UID = "uid"
    ABBR = "abbr"
    CREATED_AT = "created_at"
    DATE = "date"
    DESCRIPTION = "description"
    DOI = "doi"
    IS_LOCKED = "is_locked"
    IS_TYPE = "is_type"
    NAME = "name"
    PUBMED_ID = "pubmed_id"
    TEXT = "text"
    UPDATED_AT = "updated_at"
    URL = "url"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    TYPE_ID = "type_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    TYPE = "type", LaminRegistry.REFERENCE
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    COLLECTIONS = "collections", LaminRegistry.COLLECTION
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PROJECTS = "projects", LaminRegistry.PROJECT
    RECORDS = "records", LaminRegistry.RECORD
    TRANSFORMS = "transforms", LaminRegistry.TRANSFORM


class StorageField(RegistryField):
    """Fields of ``core.storage`` ([`LaminRegistry.STORAGE`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    INSTANCE_UID = "instance_uid"
    IS_LOCKED = "is_locked"
    REGION = "region"
    ROOT = "root"
    TYPE = "type"
    UPDATED_AT = "updated_at"
    # foreign keys
    BRANCH_ID = "branch_id"
    CREATED_BY_ID = "created_by_id"
    CREATED_ON_ID = "created_on_id"
    RUN_ID = "run_id"
    SPACE_ID = "space_id"
    # relations to one record
    BRANCH = "branch", LaminRegistry.BRANCH
    CREATED_BY = "created_by", LaminRegistry.USER
    CREATED_ON = "created_on", LaminRegistry.BRANCH
    RUN = "run", LaminRegistry.RUN
    SPACE = "space", LaminRegistry.SPACE
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT


class BranchField(RegistryField):
    """Fields of ``core.branch`` ([`LaminRegistry.BRANCH`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    NAME = "name"
    # foreign keys
    CREATED_BY_ID = "created_by_id"
    SPACE_ID = "space_id"
    # relations to one record
    CREATED_BY = "created_by", LaminRegistry.USER
    SPACE = "space", LaminRegistry.SPACE
    # relations to many records
    PROJECTS = "projects", LaminRegistry.PROJECT
    ULABELS = "ulabels", LaminRegistry.ULABEL
    USERS = "users", LaminRegistry.USER


class SpaceField(RegistryField):
    """Fields of ``core.space`` ([`LaminRegistry.SPACE`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    DESCRIPTION = "description"
    NAME = "name"
    # foreign keys
    CREATED_BY_ID = "created_by_id"
    # relations to one record
    CREATED_BY = "created_by", LaminRegistry.USER


class UserField(RegistryField):
    """Fields of ``core.user`` ([`LaminRegistry.USER`][])."""

    ID = "id"
    UID = "uid"
    CREATED_AT = "created_at"
    HANDLE = "handle"
    NAME = "name"
    UPDATED_AT = "updated_at"
    # relations to many records
    ARTIFACTS = "artifacts", LaminRegistry.ARTIFACT
    BRANCHES = "branches", LaminRegistry.BRANCH
    CREATED_ARTIFACTS = "created_artifacts", LaminRegistry.ARTIFACT
    CREATED_RUNS = "created_runs", LaminRegistry.RUN
    CREATED_TRANSFORMS = "created_transforms", LaminRegistry.TRANSFORM
    LINKED_IN_RECORDS = "linked_in_records", LaminRegistry.RECORD
    PROJECTS = "projects", LaminRegistry.PROJECT


REGISTRY_FIELDS: dict[LaminRegistry, type[RegistryField]] = {
    LaminRegistry.ARTIFACT: ArtifactField,
    LaminRegistry.COLLECTION: CollectionField,
    LaminRegistry.RUN: RunField,
    LaminRegistry.TRANSFORM: TransformField,
    LaminRegistry.RECORD: RecordField,
    LaminRegistry.ULABEL: ULabelField,
    LaminRegistry.FEATURE: FeatureField,
    LaminRegistry.SCHEMA: SchemaField,
    LaminRegistry.PROJECT: ProjectField,
    LaminRegistry.REFERENCE: ReferenceField,
    LaminRegistry.STORAGE: StorageField,
    LaminRegistry.BRANCH: BranchField,
    LaminRegistry.SPACE: SpaceField,
    LaminRegistry.USER: UserField,
}
"""The field enum of each registry."""


def normalize_str_list(value: str | Iterable[str] | None) -> list[str] | None:
    """Return a list of plain strings; enum members such as ``ArtifactKind.DATASET`` become their values."""
    if value is None:
        return None
    values = [value] if isinstance(value, str) else list(value)
    return [plain_value(item) for item in values]
