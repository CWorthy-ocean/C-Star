"""Orchestration models: blueprints, steps and workplans.

A step is referenced by its name (`build`) or, when it belongs to another
workplan run declared under a workplan's `runs`, by the token `<step>@<alias>`
(`build@spinup`); see `StepRef`.
"""

import re
import typing as t
import uuid
from abc import ABC
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from datetime import datetime
from enum import StrEnum, auto
from pathlib import Path
from urllib.parse import quote, unquote

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    FilePath,
    HttpUrl,
    PlainSerializer,
    PositiveInt,
    PrivateAttr,
    SerializationInfo,
    StringConstraints,
    ValidationInfo,
    WithJsonSchema,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic.json_schema import GetJsonSchemaHandler, JsonSchemaValue
from pydantic_core import CoreSchema

from cstar.base.adapter import CstarAdaptationError
from cstar.base.application_names import canonical_application
from cstar.base.exceptions import CstarExpectationFailed
from cstar.base.gitutils import require_codebase_url
from cstar.base.provenance import HASH_RECIPE_VERSION, canonical_hash
from cstar.base.utils import generate_schema_ref, lazy_import, slugify
from cstar.execution.file_system import StateDirectoryManager
from cstar.orchestration.serialization import register_representer, strenum_representer
from cstar.system.migration import (
    KEY_SV,
    VersionedDocument,
    schema_version_of,
    version_key,
)

RequiredString: t.TypeAlias = t.Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1),
]
"""A non-empty string with no leading or trailing whitespace."""

ApplicationName: t.TypeAlias = t.Annotated[
    RequiredString, AfterValidator(canonical_application)
]
"""An application name, stripped, with an earlier name replaced by the current one."""

CONTENT_HASH_SCHEME: t.Final[str] = f"bp-v{HASH_RECIPE_VERSION}"
"""The scheme every `Blueprint.content_hash` is tagged with."""

LEGACY_TRANSFORMED_NAME_SUFFIX: t.Final[str] = " (transformed)"
"""The suffix releases before 0.17 appended to a workplan's name in its transformed copy."""

RUN_ALIAS_SEPARATOR: t.Final[str] = "@"
"""The character separating a step name from the alias of an external workplan
run in a step reference token, e.g. `build@spinup`."""

StepName: t.TypeAlias = t.Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        pattern=rf"^[^{re.escape(RUN_ALIAS_SEPARATOR)}]+$",
    ),
]
"""A `RequiredString` that does not contain `RUN_ALIAS_SEPARATOR`."""

nx = lazy_import("networkx")

KeyValueStore: t.TypeAlias = dict[
    str,
    bool
    | str
    | float
    | list[str]
    | list[float]
    | dict[
        str,
        t.Any,
    ],
]
"""A collection of user-defined key-value pairs."""

KEY_CLOBBER: t.Final[str] = "clobber"
"""The `workflow_overrides` key indicating a step's prior state should be
cleared and re-executed."""

KEY_RESUME: t.Final[str] = "resume"
"""The `workflow_overrides` key indicating a step's failed prior attempt should
be resumed in place (no clobber) by an application that supports it."""

KEY_PRE_RUN: t.Final[str] = "pre_run"
"""The `workflow_overrides` key indicating a step should perform every stage
before its model launch (stage inputs, clone and compile, generate the
namelist) and then stop, by an application that supports it. A later run of
the same step attaches to the prepared working directory."""

KEY_BUILD_PINS: t.Final[str] = "build_pins"
"""The `workflow_overrides` key holding the run's build pin directory, which a
step's job adopts its build through (set on submit, in memory, for an application
that builds ahead). A resumed step attaches to its own build and ignores it."""

KEY_REBUILD: t.Final[str] = "rebuild_request"
"""The `workflow_overrides` key holding a submit's request for a fresh build (the
id of ``--rebuild`` on submit, set in memory for an application that builds
ahead). A resumed step attaches to its own build and ignores it."""

KEY_SCHEDULER: t.Final[str] = "scheduler"
"""The compute key every scheduler launcher reads its resources from:
`compute_overrides["scheduler"]` per step and `compute_environment.scheduler`
workplan-wide."""

KEY_LEGACY_SLURM: t.Final[str] = "slurm"
"""The key that held scheduler resources in workplans older than schema
`SCHEDULER_KEY_SINCE`. Older documents are read with it renamed to
`KEY_SCHEDULER`; a newer one that uses it is refused."""

SCHEDULER_KEY_SINCE: t.Final[str] = "1.3.0"
"""The first workplan schema that reads scheduler resources only from
`KEY_SCHEDULER`."""

SCHEDULER_LAUNCHER_NAMES: t.Final[frozenset[str]] = frozenset({"slurm", "pbs"})
"""The names of the launchers that submit each step as a batch job to a scheduler.

The launchers themselves are listed in `cstar.orchestration.launch.registry`, which
this module cannot import; a test keeps the two in step."""

LAUNCHER_NAMES: t.Final[frozenset[str]] = (
    frozenset({"local"}) | SCHEDULER_LAUNCHER_NAMES
)
"""The names `compute_environment.launcher` accepts."""

COMPUTE_OVERRIDE_KEYS: t.Final[frozenset[str]] = frozenset({KEY_SCHEDULER, "local"})
"""The top-level keys of `Step.compute_overrides`.

`scheduler` holds the resources for whichever scheduler launcher submits the
step; each other key is a launcher's name and holds options only that launcher
understands (today `local`). A top-level key outside this set would be silently
ignored at submission and is rejected as a misconfiguration."""


def rename_legacy_scheduler_key(block: t.Any, where: str) -> t.Any:
    """Return `block` with the legacy `slurm` key renamed to `scheduler`.

    The rename ignores the document's schema version: `scheduler` is accepted
    at every version. The input is never changed, because the same data is
    validated more than once and callers keep their raw mappings.

    Parameters
    ----------
    block : t.Any
        A `compute_environment` or a step's `compute_overrides`.
    where : str
        Where `block` sits in the document, for the error message.

    Returns
    -------
    t.Any
        `block` itself when it is not a mapping or has no `slurm` key,
        otherwise a new dict with the key renamed.

    Raises
    ------
    ValueError
        If `block` holds both `slurm` and `scheduler`.
    """
    if not isinstance(block, Mapping) or KEY_LEGACY_SLURM not in block:
        return block
    if KEY_SCHEDULER in block:
        msg = (
            f"{where} sets both {KEY_LEGACY_SLURM!r} and {KEY_SCHEDULER!r}; "
            f"keep only {KEY_SCHEDULER!r}"
        )
        raise ValueError(msg)
    return {
        (KEY_SCHEDULER if key == KEY_LEGACY_SLURM else key): value
        for key, value in block.items()
    }


TargetDirectoryPath = t.Annotated[
    Path,
    PlainSerializer(str, return_type=str),
    WithJsonSchema({"type": "string"}, mode="serialization"),
]
"""Path to a directory that may not exist until runtime."""


class ConfiguredBaseModel(BaseModel):
    """Base-model configuring common instantiation and validation behavior
    for subclasses.
    """

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        from_attributes=True,
        str_strip_whitespace=True,
        use_attribute_docstrings=True,
        ser_json_inf_nan="constants",
    )
    """Configures the behavior of the pydantic model. An infinite float (``.inf`` in
    YAML) stays one in a JSON-mode dump; under pydantic's default a wrap serializer
    turns it into ``None``, so a save, hash or template fill would record a different
    setting. The outermost model's setting governs, so it lives on this base."""


class PathLocation(ConfiguredBaseModel):
    """A file or directory path in a blueprint, under a `location` key.

    The key is named `location` so that a relative value in a blueprint file is
    anchored to the blueprint file's directory by
    `cstar.orchestration.serialization.anchor_locations` when the file is
    loaded, the same rule as for dataset locations. In a workplan, placeholders
    such as ``{{output_dir: <step>}}`` are filled before validation. The path
    is not checked for existence: a placeholder's path does not exist until
    its step has run. Compare `Resource`, a data resource that may also be
    remote or pre-partitioned.
    """

    location: Path
    """The path; relative values are anchored to the blueprint file's directory."""

    @field_validator("location", mode="after")
    @classmethod
    def _expand_user(cls, value: Path) -> Path:
        return value.expanduser()


class Resource(ConfiguredBaseModel):
    location: FilePath | HttpUrl | str
    """Location of the file to retrieve."""

    partitioned: bool = Field(default=False, init=False)
    """Flag indicating whether the resource is pre-partitioned."""


class VersionedResource(Resource):
    """A physical asset that is used as an input or configuration and
    has an associated hash used to identify a specific version.
    """

    hash: RequiredString
    """Expected hash of the file."""


class DocLocMixin(ConfiguredBaseModel):
    """Mixin model for documentation and locking fields that are used throughout the schema."""

    documentation: str = Field(default="", validate_default=False)
    """Description of input data provenance; used in provenance roll-up."""

    locked: bool = Field(default=False, init=False, frozen=True)
    """Mutability of the parameter set."""


DataResource: t.TypeAlias = Resource | VersionedResource
"""A physical resource identifying a source of data."""


class Dataset(DocLocMixin):
    """A dataset contains a data block alongside documentation and locking fields."""

    data: list[DataResource]
    """A list of one or more data resources."""

    def __len__(self) -> int:
        """Return the number of data resources in the dataset."""
        if isinstance(self.data, list):
            return len(self.data)
        return 1 if self.data else 0


class PathFilter(ConfiguredBaseModel):
    """A filter used to specify a subset of files."""

    directory: str | None = Field(default="", validate_default=False)
    """Subdirectory that should be searched or kept."""

    files: list[str] = Field(default_factory=list, validate_default=False)
    """List of specific file names that must be kept.

    File name filtering is combined with the directory filter, if one
    is provided."""


class CodeRepository(DocLocMixin):
    """Reference to a remote code repository with optional path filtering
    and point-in-time specification.
    """

    location: HttpUrl | str
    """Location of the remote code repository."""

    commit: str = Field(default="", validate_default=False)
    """A specific commit to be used."""

    branch: str = Field(default="", validate_default=False)
    """A specific branch to be used."""

    filter: PathFilter | None = Field(default=None, validate_default=False)
    """A filter specifying the files to be retrieved and persisted from the repository."""

    @property
    def checkout_target(self) -> str:
        """Return the commit if specified, else the branch"""
        return self.commit or self.branch

    @model_validator(mode="after")
    def _model_validator(self) -> "CodeRepository":
        """Perform validation on the model after field-level validation is complete.

        - Ensure that one of commit or branch checkout target is supplied
        """
        if self.commit and self.branch:
            msg = "Supply only one of commit hash or branch."
            raise ValueError(msg)

        if not self.commit and not self.branch:
            msg = "Either the commit hash or branch must be supplied."
            raise ValueError(msg)

        return self


def _cloneable(repo: CodeRepository) -> CodeRepository:
    require_codebase_url(str(repo.location))
    return repo


RemoteCodeRepository = t.Annotated[CodeRepository, AfterValidator(_cloneable)]
"""A `CodeRepository` that C-Star clones and builds, so its `location` must be a
remote repository URL (`cstar.base.gitutils.require_codebase_url`). Run-time and
compile-time code may also be a local directory and uses `CodeRepository`."""


class BlueprintState(StrEnum):
    """The allowed states for a work plan."""

    NotSet = auto()
    """Default, unset value."""

    Draft = auto()
    """A blueprint that has not been validated."""

    Validated = auto()
    """A blueprint that has been validated."""


class Application(StrEnum):
    """The supported application types."""

    UCLA_ROMS = "ucla_roms"
    """A UCLA-ROMS simulation, in any ucla-roms configuration (MARBL, no BGC, or CDR-LiTE)."""
    HELLO_WORLD = "hello_world"
    """Sample custom application."""
    PLOTTER = "plotter"
    """Demo plotting application."""
    NEST_IC = "nest_ic"
    """Application performing a nested simulation run."""
    UPSCALER = "upscaler"
    """Application performing an upscaled simulation run."""
    FLUX_CORRECTION = "flux_correction"
    """Application making the flux correction an offline run reads."""


class BlueprintCore(ConfiguredBaseModel):
    """Model used for metadata-only loading of blueprints"""

    name: RequiredString
    """A unique, user-friendly name for this blueprint."""

    application: ApplicationName
    """The process type to be executed by the blueprint."""

    schema_version: str = "1.0.0"
    """The schema version for the document."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="allow",
    )
    """Configuration allowing extra field data."""


CatalogSpecKind: t.TypeAlias = t.Literal[
    "ModelSpec", "DomainSpec", "ForcingSpec", "OutputSpec", "CdrSpec"
]
"""The kinds of spec a catalog holds; each is the name of a spec directory."""


class GeneratedBy(ConfiguredBaseModel):
    """The event that produced a document."""

    tool: RequiredString
    """The producer: an application such as `forge`, or another C-Star tool such
    as `wizard`. Not validated against the application registry, as not every
    producer is an application."""

    id: RequiredString = Field(default_factory=lambda: str(uuid.uuid4()))
    """Identifies this event, so a copied or edited document still says where it
    came from. A uuid4 minted when the model is created and never recomputed: a
    value loaded from a file is kept."""

    system: str = Field(default="")
    """The C-Star system the producer ran on; empty if unknown."""

    versions: dict[str, str] = Field(default_factory=dict)
    """The versions of the packages involved, keyed by package name."""

    run_id: str = Field(default="")
    """The workplan run id, when a workplan step produced the document."""

    working_dir: str = Field(default="")
    """Where the producer wrote its artifacts; informational, as artifacts can
    move."""


class BlueprintIdentity(ConfiguredBaseModel):
    """Identifies a blueprint document by application, name and content hash.

    This is identity, not location: compare `DeferredBlueprintRef`, which
    locates the blueprint file an upstream step will write.
    """

    # Required rather than defaulted: C-Star rewrites blueprints with
    # `exclude_defaults`, which would drop a defaulted tag and leave the
    # reference unloadable.
    kind: t.Literal["Blueprint"]
    """The kind of document referenced; selects the model a reference loads as."""

    application: ApplicationName
    """The application the referenced blueprint belongs to."""

    name: RequiredString
    """The name of the referenced blueprint."""

    content_hash: str = Field(default="")
    """A fingerprint of the referenced blueprint's configuration."""

    @classmethod
    def of(cls, blueprint: "Blueprint") -> "BlueprintIdentity":
        """Identify a blueprint by its application, name and content hash.

        Parameters
        ----------
        blueprint : Blueprint
            The blueprint to identify.

        Returns
        -------
        BlueprintIdentity
        """
        return cls(
            kind="Blueprint",
            application=blueprint.application,
            name=blueprint.name,
            content_hash=blueprint.content_hash(),
        )


class SpecSelection(ConfiguredBaseModel):
    """Records a composable spec by name and where it came from.

    Applications that compose a run from catalog specs extend this for their
    own records (forge's `SpecRef`); `CatalogSpecRef` is the cross-application
    form a derived document cites.
    """

    name: str = Field(default="")
    """The catalog entry name; empty for a spec authored from scratch."""

    origin: str = Field(default="")
    """Where the spec came from, e.g. `catalog`, `custom` or `model_default`; empty when unknown."""

    modified: bool = Field(default=False)
    """Whether the spec was edited after it was selected."""


class CatalogSpecRef(SpecSelection):
    """A reference to a catalog spec a document was derived from."""

    kind: CatalogSpecKind
    """The kind of spec referenced."""

    name: RequiredString
    """The name of the referenced spec."""


ProvenanceRef: t.TypeAlias = t.Annotated[
    BlueprintIdentity | CatalogSpecRef,
    Field(discriminator="kind"),
]
"""A reference to something a document was derived from, told apart by `kind`."""


class Provenance(ConfiguredBaseModel):
    """Records what produced a document and what it was derived from.

    Applications may subclass it to add application-specific fields.
    """

    generated_at: datetime | None = Field(default=None)
    """When the document was generated."""

    generated_by: GeneratedBy | None = Field(default=None)
    """The event that produced the document."""

    derived_from: list[ProvenanceRef] = Field(default_factory=list)
    """The blueprints and catalog specs the document was derived from."""


class ComputeNeeds(ConfiguredBaseModel):
    """What a run asks of the scheduler: its tasks, which of them need a GPU,
    and whether it must stay on one node.
    """

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        **ConfiguredBaseModel.model_config,
        frozen=True,
    )
    """Configures the behavior of the pydantic model."""

    tasks: int = Field(default=1, ge=1)
    """The MPI tasks, or processes, the run needs."""

    gpu_tasks: int = Field(default=0, ge=0)
    """Of those tasks, how many each need one GPU; zero for a CPU run."""

    single_node: bool = Field(default=False)
    """Whether the run's work is confined to a single node.

    `True` marks an application that runs as one process (threads, or a
    local dask scheduler) rather than an MPI job, so its CPU requirement
    cannot usefully span nodes. The scheduler launcher then pins the job
    to one node and clamps the task count to the target queue's CPUs per
    node instead of requesting additional nodes it could never use.
    """

    nodes: PositiveInt | None = Field(default=None)
    """The node count the run must span; `None` lets the launcher choose.

    A GPU run whose ranks are laid out per node sets it, so that the task
    count the run was sized for lands on that many nodes. Left unset, the
    launcher picks the fewest nodes that hold the run's GPUs.
    """

    @model_validator(mode="after")
    def _gpu_tasks_within_tasks(self) -> t.Self:
        """Reject a run that asks for more GPU tasks than it has tasks."""
        if self.gpu_tasks > self.tasks:
            msg = f"gpu_tasks ({self.gpu_tasks}) cannot exceed tasks ({self.tasks})"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _single_node_spans_one_node(self) -> t.Self:
        """Reject a run confined to one node that also asks for more than one."""
        if self.single_node and self.nodes not in (None, 1):
            msg = (
                f"single_node is set but nodes={self.nodes}; a single-node run "
                "must use nodes=1 (or leave nodes unset)"
            )
            raise ValueError(msg)
        return self

    def scheduler_overrides(self) -> dict[str, int | bool]:
        """Return these needs as the step's ``compute_overrides["scheduler"]`` entries.

        This is the one place that shape is derived from a blueprint's needs.
        Flags that are off are omitted, so an explicitly declared value is never
        overwritten when the result is merged into a step's overrides.

        Returns
        -------
        dict[str, int | bool]
            ``num_cpus``, plus ``single_node`` when set, ``num_gpus`` when the
            run needs GPUs and ``num_nodes`` when the run fixes its node count.
        """
        overrides: dict[str, int | bool] = {"num_cpus": self.tasks}
        if self.single_node:
            overrides["single_node"] = True
        if self.gpu_tasks > 0:
            overrides["num_gpus"] = self.gpu_tasks
        if self.nodes is not None:
            overrides["num_nodes"] = self.nodes
        return overrides


KEY_SCHEMA: t.Final[str] = "$schema"
"""The blueprint key naming the published JSON schema the blueprint follows."""


def _declare_schema_ref(schema: dict[str, t.Any]) -> None:
    """Declare the optional ``$schema`` key in a blueprint's JSON schema.

    The serializer writes the key into every dump and every loader strips it, so
    the published schema must accept it alongside ``additionalProperties: false``.
    """
    schema["properties"] = {
        KEY_SCHEMA: {
            "description": "The URL of the published JSON schema the blueprint follows.",
            "title": KEY_SCHEMA,
            "type": "string",
        },
        **schema.get("properties", {}),
    }


class Blueprint(ConfiguredBaseModel, VersionedDocument, ABC):
    """Common elements of all blueprints."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        json_schema_extra=_declare_schema_ref
    )
    """Declares the ``$schema`` key the serializer writes in the JSON schema."""

    SCHEMA_LABEL: t.ClassVar[str] = "blueprint"

    name: RequiredString
    """A unique, user-friendly name for this blueprint."""

    description: RequiredString
    """A user-friendly description of the scenario to be executed by the blueprint."""

    application: RequiredString
    """The process type to be executed by the blueprint."""

    state: BlueprintState = BlueprintState.NotSet
    """The current validation status of the blueprint."""

    schema_version: str = "1.1.0"
    """The schema version for the document."""

    working_dir: TargetDirectoryPath | None = Field(default=None)
    """Directory the application writes to; omitted, C-Star uses ``CSTAR_DATA_HOME/blueprint_runs/<application>/<name>``."""

    provenance: Provenance = Field(default_factory=Provenance)
    """What produced this blueprint and what it was derived from; empty when not recorded."""

    @property
    def compute_needs(self) -> ComputeNeeds:
        """What a run of this blueprint asks of the scheduler.

        Defaults to one CPU task. Subclasses override this.
        """
        return ComputeNeeds()

    @property
    def cpus_needed(self) -> int:
        """The number of CPUs needed to run this blueprint (``compute_needs.tasks``)."""
        return self.compute_needs.tasks

    @property
    def single_node(self) -> bool:
        """Whether this blueprint's work is confined to a single node
        (``compute_needs.single_node``).
        """
        return self.compute_needs.single_node

    @property
    def effective_working_dir(self) -> Path:
        """The directory this blueprint runs in.

        ``working_dir`` when the blueprint declares one, otherwise C-Star's
        default location for its application and name
        (:meth:`~cstar.execution.file_system.StateDirectoryManager.blueprint_run_dir`).
        Consumers read this, not ``working_dir``, so an omitted value is
        resolved in one place.
        """
        if self.working_dir is not None:
            return self.working_dir
        return StateDirectoryManager.blueprint_run_dir(self.application, self.name)

    def content_hash(self) -> str:
        """A fingerprint of the blueprint's configuration (see `_hashed_content`).

        Returns
        -------
        str
            ``<CONTENT_HASH_SCHEME>:<hex>``, the SHA-256 hex digest of the
            configuration tagged with the recipe that computed it.
        """
        return f"{CONTENT_HASH_SCHEME}:{canonical_hash(self._hashed_content())}"

    def integrity_problem(self) -> str | None:
        """Describe how the blueprint's recorded integrity check fails, if it does.

        The base provenance records no hash, so there is nothing to check and this
        returns `None`. An application whose provenance records a content hash
        overrides it to compare the record with the content it holds, so a loader
        can report a file edited by hand since it was written.

        Returns
        -------
        str | None
            A message for the user when the check fails, otherwise `None`.
        """
        return None

    def stamped_for_write(self) -> t.Self:
        """Return the blueprint as it is to be written, with its provenance completed.

        The generic write path (`model_to_yaml`) calls this on every blueprint, so
        whatever the file records about its content is true of the content it
        holds, however the blueprint was built (loaded, overridden, rewritten). The
        base provenance records nothing derived from the content, so this returns
        `self`. An application that records, for example, a content hash overrides
        it to return a copy carrying the current one; it never changes `self`.

        Returns
        -------
        Self
            `self`, or a copy with its provenance completed.
        """
        return self

    def _hashed_content(self) -> dict[str, t.Any]:
        """The configuration `content_hash` covers.

        Only the fields that differ from their defaults count, so a field added
        with a default (a minor schema bump) leaves the hash of every existing
        blueprint unchanged, and writing a default out is not an edit. The
        metadata fields (`BLUEPRINT_METADATA_FIELDS`) and the schema reference
        are excluded, so renaming or moving a blueprint does not change it.

        An application that leaves more out overrides this, starting from the
        base dump. A change to what it returns changes recorded hashes: bump
        `HASH_RECIPE_VERSION` with it.

        Returns
        -------
        dict[str, Any]
            The JSON-able configuration.
        """
        return self.model_dump(
            mode="json",
            exclude_defaults=True,
            exclude={*BLUEPRINT_METADATA_FIELDS, KEY_SCHEMA},
        )

    @property
    def schema_ref(self) -> str:
        """The URL of the published JSON schema the blueprint's ``$schema`` names."""
        return generate_schema_ref(self.application, self.schema_version)

    @classmethod
    @t.override
    def schema_label(cls) -> str:
        """Name a blueprint in messages by its application."""
        application = cls.model_fields["application"].default
        return application if isinstance(application, str) else cls.SCHEMA_LABEL

    @field_validator("application", mode="after")
    @classmethod
    def _canonicalize_application(cls, value: str) -> str:
        """Replace an earlier application name with the current one.

        A validator rather than the `ApplicationName` annotation: every concrete
        blueprint redeclares `application`, and a redeclared field takes the
        subclass's annotation, dropping annotation-level validators.
        """
        return canonical_application(value)

    @field_validator("working_dir", mode="after")
    @classmethod
    def _resolve_out_dir(
        cls,
        value: Path | None,
        _info: "ValidationInfo",
    ) -> Path | None:
        return None if value is None else value.expanduser().resolve()

    @model_serializer(mode="wrap")
    def serialize_with_schema_ref(
        self,
        handler: Callable[[BaseModel], dict[str, t.Any]],
        info: "SerializationInfo",
    ) -> dict[str, t.Any]:
        data = handler(self)
        if not info.exclude or KEY_SCHEMA not in info.exclude:
            return {KEY_SCHEMA: self.schema_ref, **data}
        return data


BLUEPRINT_METADATA_FIELDS: t.Final[frozenset[str]] = frozenset(Blueprint.model_fields)
"""The blueprint keys that carry no run configuration.

Every field declared on `Blueprint` is metadata; an application's configuration
lives on its subclass."""


class WorkplanState(StrEnum):
    """The allowed states for a work plan."""

    NotSet = auto()

    Draft = auto()
    """A workflow that has not been validated."""

    Validated = auto()
    """A workflow that has been validated."""


class DeferredBlueprintRef(BaseModel):
    """A reference to a blueprint that is generated by an upstream step.

    The blueprint file does not exist when the workplan is scheduled; it is
    located in the producing step's output directory at runtime. This is
    location, not identity: compare `BlueprintIdentity`.
    """

    SCHEME: t.ClassVar[str] = "step://"
    """URI scheme used as the command-line wire form of a deferred reference."""

    from_step: RequiredString
    """The name of the step that generates the blueprint."""

    filename: str = Field(default="")
    """Optional name of the blueprint file within the producing step's output
    directory.

    When omitted, exactly one blueprint file must exist in the producing
    step's output directory.
    """

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
        use_attribute_docstrings=True,
    )
    """Configures the behavior of the pydantic model."""

    @field_validator("from_step", mode="after")
    @classmethod
    def _canonical_step(cls, value: str) -> str:
        """Store the producing step in the canonical `StepRef` form."""
        return str(StepRef.parse(value))

    def __str__(self) -> str:
        """Return the reference as a ``step://`` URI.

        The step name and filename are URL-quoted so the URI can be split
        unambiguously on ``/``.

        Returns
        -------
        str
        """
        uri = f"{self.SCHEME}{quote(self.from_step, safe='')}"
        if self.filename:
            uri = f"{uri}/{quote(self.filename, safe='')}"
        return uri

    @classmethod
    def matches(cls, uri: str) -> bool:
        """Return `True` when the supplied URI uses the deferred-blueprint scheme.

        Parameters
        ----------
        uri : str
            The URI to inspect.

        Returns
        -------
        bool
        """
        return uri.strip().casefold().startswith(cls.SCHEME)

    @classmethod
    def from_uri(cls, uri: str) -> "DeferredBlueprintRef":
        """Parse a ``step://`` URI produced by `__str__` back into a reference.

        Parameters
        ----------
        uri : str
            The URI to parse.

        Returns
        -------
        DeferredBlueprintRef

        Raises
        ------
        ValueError
            If the URI does not use the deferred-blueprint scheme.
        """
        if not cls.matches(uri):
            msg = f"Not a deferred blueprint URI: {uri!r}"
            raise ValueError(msg)

        # the scheme matched case-insensitively; strip it by length
        remainder = uri.strip()[len(cls.SCHEME) :]
        step_part, _, file_part = remainder.partition("/")
        return cls(
            from_step=unquote(step_part),
            filename=unquote(file_part),
        )


class InlineBlueprintRef(BaseModel):
    """A marker declaring that a step's blueprint is built from its overrides.

    No blueprint file exists; the blueprint is synthesized from the
    application's model plus the step's ``blueprint_overrides``.
    """

    TOKEN: t.ClassVar[str] = "inline"
    """YAML token declaring that a step's blueprint is built from its overrides."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
        use_attribute_docstrings=True,
    )
    """Configures the behavior of the pydantic model."""

    def __str__(self) -> str:
        """Return the ``inline`` token.

        Returns
        -------
        str
        """
        return self.TOKEN

    @classmethod
    def matches(cls, value: str) -> bool:
        """Return `True` when the supplied value is the inline token.

        Parameters
        ----------
        value : str
            The value to inspect.

        Returns
        -------
        bool
        """
        return value.strip().casefold() == cls.TOKEN

    @model_serializer(mode="plain")
    def _serialize(self) -> str:
        """Serialize as the ``inline`` token so a dumped step reads as authored."""
        return self.TOKEN

    @classmethod
    def __get_pydantic_json_schema__(
        cls,
        core_schema: CoreSchema,
        handler: GetJsonSchemaHandler,
    ) -> JsonSchemaValue:
        """Advertise the ``inline`` token in the generated JSON schema."""
        return {
            "const": cls.TOKEN,
            "description": "Build the blueprint from the application's model "
            "plus this step's `blueprint_overrides`.",
        }


class StepRef(BaseModel):
    """A reference to a step of this workplan or of an external workplan run.

    The wire form is `<step>` for a step of the current workplan and
    `<step>@<alias>` for a step of the external run declared as `<alias>` under
    the workplan's `runs`.
    """

    step: StepName
    """The step's name."""

    run: str = Field(default="")
    """The alias of the external run declared under `runs`; empty for a step of
    the current workplan."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
        use_attribute_docstrings=True,
        frozen=True,
    )
    """Configures the behavior of the pydantic model."""

    @classmethod
    def parse(cls, token: str) -> "StepRef":
        """Parse a step reference token.

        Parameters
        ----------
        token : str
            A step name, or `<step>@<alias>` for a step of an external run.

        Returns
        -------
        StepRef

        Raises
        ------
        ValueError
            If the token has an empty step or alias, or more than one separator.
        """
        step, sep, run = token.strip().partition(RUN_ALIAS_SEPARATOR)

        if RUN_ALIAS_SEPARATOR in run or not step.strip() or (sep and not run.strip()):
            msg = (
                f"Invalid step reference {token!r}; expected `<step>` or "
                f"`<step>{RUN_ALIAS_SEPARATOR}<alias>`"
            )
            raise ValueError(msg)

        return cls(step=step, run=run.strip())

    @property
    def is_external(self) -> bool:
        """Whether the step belongs to an external workplan run.

        Returns
        -------
        bool
        """
        return bool(self.run)

    def __str__(self) -> str:
        """Return the token form of the reference."""
        return f"{self.step}{RUN_ALIAS_SEPARATOR}{self.run}" if self.run else self.step


class RunRef(ConfiguredBaseModel):
    """A reference to an external workplan run."""

    run_id: RequiredString
    """The run referenced: its run-id, `run://<uuid>`, or the path of its run
    directory (a relative path is resolved against the workplan file's
    directory). May be a `{{name}}` runtime-variable placeholder filled when the
    workplan is scheduled; scheduling replaces it with the run's run-id."""

    id: str = Field(default="")
    """The uuid of the run resolved when the workplan was scheduled; empty in an
    authored workplan."""

    path: str = Field(default="")
    """The run directory a reference by path resolved to when the workplan was
    scheduled; empty otherwise."""

    start_at: datetime | None = Field(default=None)
    """The start time of the exact run record resolved when the workplan was
    scheduled; `None` in an authored workplan."""

    @model_validator(mode="before")
    @classmethod
    def _coerce_bare_run_id(cls, value: t.Any) -> t.Any:
        """Accept a bare string as shorthand for `{"run_id": <string>}`."""
        return {"run_id": value} if isinstance(value, str) else value


class Step(ConfiguredBaseModel):
    """An individual unit of execution within a workplan."""

    name: StepName
    """The user-friendly name of the step."""

    application: ApplicationName
    """The user-friendly name of the application executed in the step."""

    blueprint_path: FilePath | DeferredBlueprintRef | InlineBlueprintRef | str = Field(
        alias="blueprint"
    )
    """The blueprint that will be executed in this step.

    A relative path is resolved against the directory of the workplan file
    when the workplan is checked or run, not against the current working
    directory. A mapping with a `from_step` key defers the blueprint to one
    generated by an upstream step at runtime. The token `inline` builds the
    blueprint from the application's model plus `blueprint_overrides`."""

    depends_on: list[RequiredString] = Field(
        default_factory=list,
        frozen=True,
    )
    """An optional list of external step names that must execute prior to this step.

    Cycles are not permitted.
    """

    blueprint_overrides: KeyValueStore = Field(
        default_factory=dict,
        validate_default=False,
        frozen=True,
    )
    """A collection of key-value pairs specifying overrides for blueprint attributes."""

    compute_overrides: KeyValueStore = Field(
        default_factory=dict,
        validate_default=False,
        frozen=True,
    )
    """A collection of key-value pairs specifying overrides for compute attributes."""

    workflow_overrides: KeyValueStore = Field(
        default_factory=dict,
        validate_default=False,
        frozen=True,
    )
    """A collection of key-value pairs specifying overrides for workflow attributes."""

    directives: KeyValueStore = Field(
        default_factory=dict,
        validate_default=False,
        frozen=True,
    )
    """A collection of key-value pairs specifying configuration for runtime directives."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        polymorphic_serialization=True,
    )
    """Configures the behavior of the pydantic model."""

    @field_validator("blueprint_path", mode="before")
    @classmethod
    def _inline_token(cls, value: t.Any) -> t.Any:
        """Convert the ``inline`` token to an `InlineBlueprintRef`.

        A relative file literally named ``inline`` must be written ``./inline``.
        An empty mapping is rejected so the token is the only spelling of an
        inline blueprint.
        """
        if isinstance(value, str) and InlineBlueprintRef.matches(value):
            return InlineBlueprintRef()
        if isinstance(value, Mapping) and not value:
            msg = (
                "blueprint mapping must name `from_step`; use the token "
                f"{InlineBlueprintRef.TOKEN!r} for an inline blueprint"
            )
            raise ValueError(msg)
        return value

    @field_validator("depends_on", mode="after")
    @classmethod
    def _canonical_dependencies(
        cls, value: Sequence[str], info: ValidationInfo
    ) -> list[str]:
        """Store every dependency in the canonical `StepRef` form.

        Every consumer (planner nodes, status maps, workplan checks) then
        compares the same string, whatever whitespace the author used around
        the `@` of an external reference. A malformed entry is reported with
        the step it belongs to.
        """
        canonical: list[str] = []
        for entry in value:
            try:
                canonical.append(str(StepRef.parse(entry)))
            except ValueError as ex:
                msg = f"step {info.data.get('name')!r} dependency {entry!r}: {ex}"
                raise ValueError(msg) from ex
        return canonical

    @field_validator("workflow_overrides", mode="after")
    @classmethod
    def _exclusive_rerun_modes(cls, value: KeyValueStore) -> KeyValueStore:
        """Reject a step marked for resume together with clobber or pre-run."""
        if value.get(KEY_CLOBBER, False) and value.get(KEY_RESUME, False):
            raise ValueError(
                f"workflow_overrides {KEY_CLOBBER!r} and {KEY_RESUME!r} are "
                "mutually exclusive: a step is either re-run from scratch or resumed"
            )
        if value.get(KEY_PRE_RUN, False) and value.get(KEY_RESUME, False):
            raise ValueError(
                f"workflow_overrides {KEY_PRE_RUN!r} and {KEY_RESUME!r} are "
                "mutually exclusive: a step is either prepared without launching "
                "or resumed"
            )
        return value

    @field_validator("compute_overrides", mode="before")
    @classmethod
    def _rename_legacy_scheduler_key(cls, value: t.Any, info: ValidationInfo) -> t.Any:
        """Read a legacy `slurm` block as `scheduler`."""
        return rename_legacy_scheduler_key(
            value, f"step {info.data.get('name')!r} compute_overrides"
        )

    @field_validator("compute_overrides", mode="after")
    @classmethod
    def _known_compute_namespaces(cls, value: KeyValueStore) -> KeyValueStore:
        """Reject compute overrides that no launcher would consume."""
        if unknown := sorted(set(value) - COMPUTE_OVERRIDE_KEYS):
            raise ValueError(
                f"unknown compute_overrides key(s) {unknown}: compute overrides "
                "must be nested under one of "
                f"({', '.join(sorted(COMPUTE_OVERRIDE_KEYS))}), "
                'e.g. {"scheduler": {"num_cpus": 16}}'
            )
        return value

    @property
    def safe_name(self) -> str:
        """Return a URL-safe version of the step name.

        Returns
        -------
        str
        """
        return slugify(self.name)

    @property
    def clobber(self) -> bool:
        """Return `True` if this step's prior state should be cleared and
        re-executed.

        Returns
        -------
        bool
        """
        return bool(self.workflow_overrides.get(KEY_CLOBBER, False))

    @property
    def resume(self) -> bool:
        """Return `True` if this step's failed prior attempt should be resumed
        in place instead of cleared and re-executed.

        Returns
        -------
        bool
        """
        return bool(self.workflow_overrides.get(KEY_RESUME, False))

    @property
    def pre_run(self) -> bool:
        """Return `True` if this step should perform every stage before its
        model launch and then stop, leaving the working directory for a later
        run to attach to.

        Returns
        -------
        bool
        """
        return bool(self.workflow_overrides.get(KEY_PRE_RUN, False))

    @property
    def build_pins(self) -> str:
        """Return the run's build pin directory, which this step's job adopts its
        build through.

        Returns
        -------
        str
            The directory, or an empty string when there is none or the step is
            resumed: a resumed step attaches to the build in its own working
            directory.
        """
        if self.resume:
            return ""
        return str(self.workflow_overrides.get(KEY_BUILD_PINS) or "")

    @property
    def rebuild_request(self) -> str:
        """Return the submit's request for a fresh build of this step's model.

        Returns
        -------
        str
            The request's id, or an empty string when there is none or the step
            is resumed: a resumed step attaches to the build in its own working
            directory.
        """
        if self.resume:
            return ""
        return str(self.workflow_overrides.get(KEY_REBUILD) or "")

    @property
    def is_deferred(self) -> bool:
        """Whether the blueprint is generated at runtime by an upstream step.

        Returns
        -------
        bool
        """
        return isinstance(self.blueprint_path, DeferredBlueprintRef)

    @property
    def is_inline(self) -> bool:
        """Whether the blueprint is built from the application's model plus
        the step's ``blueprint_overrides``.

        Returns
        -------
        bool
        """
        return isinstance(self.blueprint_path, InlineBlueprintRef)

    @field_validator("name")
    @classmethod
    def reject_reserved_keywords(cls, value: str) -> str:
        keyword = "all"
        if value == keyword:
            raise ValueError(f"The value {keyword!r} is a reserved keyword")
        return value


class Workplan(ConfiguredBaseModel, VersionedDocument):
    """A collection of executable steps and the associated configuration to run them."""

    SCHEMA_LABEL: t.ClassVar[str] = "workplan"

    schema_version: str = Field(default="1.3.0")
    """The version of the workplan schema the document was written with. A
    document without one predates versioning and reads as 1.0.0; a newer one
    than this build's loads only when it holds nothing this build does not know
    (see `VersionedDocument`)."""

    name: RequiredString
    """The name of the workplan, written as a slug: it is the default run-id."""

    description: RequiredString
    """A user-friendly description of the workplan."""

    runs: dict[str, RunRef] = Field(default_factory=dict, frozen=True)
    """External workplan runs referenced by this workplan, keyed by alias. A step
    of an external run is referenced as `<step>@<alias>`."""

    steps: Sequence[Step] = Field(
        min_length=1,
        frozen=True,
    )
    """The steps to be executed by the workplan."""

    state: WorkplanState = Field(default=WorkplanState.NotSet)
    """The current validation status of the workplan."""

    compute_environment: KeyValueStore = Field(
        default_factory=dict,
        frozen=True,
    )
    """A collection of key-value pairs specifying attributes for the target compute environment."""

    runtime_vars: list[str] = Field(
        default_factory=list,
        validate_default=False,
        frozen=True,
    )
    """A collection of user-defined variables that will be populated at runtime."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        polymorphic_serialization=True,
    )
    """Configures the behavior of the pydantic model."""

    @field_validator("name")
    @classmethod
    def require_slug_name(cls, value: str) -> str:
        """Ensure the name is its own slug: the name is the workplan's run-id.

        Parameters
        ----------
        value : str
            The name assigned to the instance

        Returns
        -------
        str
            The unchanged name

        Raises
        ------
        ValueError
            If the name differs from its slug.
        """
        if value != (slug := slugify(value)):
            msg = (
                f"workplan name {value!r} is not a valid run-id; "
                f"use {slug!r} (the id this workplan already produced)"
            )
            raise ValueError(msg)
        return value

    @model_validator(mode="before")
    @classmethod
    def _refuse_legacy_scheduler_key(cls, data: t.Any) -> t.Any:
        """Refuse `slurm` resources in a document at schema 1.3.0 or newer.

        Older documents pass through; the field validators rename their keys.

        Raises
        ------
        ValueError
            If the document's schema reads resources from `scheduler` and it
            uses `slurm` anywhere; the message names every place.
        """
        if not isinstance(data, Mapping):
            return data
        steps = data.get("steps")
        blocks = [("compute_environment", data.get("compute_environment"))] + [
            (
                f"step {step.get('name')!r} compute_overrides",
                step.get("compute_overrides"),
            )
            for step in (steps if isinstance(steps, Sequence) else [])
            if isinstance(step, Mapping)
        ]
        legacy = [
            where
            for where, block in blocks
            if isinstance(block, Mapping) and KEY_LEGACY_SLURM in block
        ]
        if not legacy:
            return data
        for where, block in blocks:
            # a block setting both keys is refused at every version, naming both
            rename_legacy_scheduler_key(block, where)

        try:
            found = version_key(schema_version_of(data.get(KEY_SV)))
        except ValueError:
            return data
        if found < version_key(SCHEDULER_KEY_SINCE):
            return data
        msg = (
            f"workplan schema {SCHEDULER_KEY_SINCE} and later read compute "
            f"resources from {KEY_SCHEDULER!r}; rename {KEY_LEGACY_SLURM!r} to "
            f"{KEY_SCHEDULER!r} in {'; '.join(legacy)}"
        )
        raise ValueError(msg)

    @field_validator("compute_environment", mode="before")
    @classmethod
    def _rename_legacy_scheduler_key(cls, value: t.Any) -> t.Any:
        """Store a legacy `slurm` block as `scheduler`.

        The raw mapping is what launchers and transforms read, so the rename
        has to reach it and not only a validated copy.
        """
        return rename_legacy_scheduler_key(value, "compute_environment")

    @field_validator("steps", mode="before")
    @classmethod
    def _deep_copy_steps(cls, value: list[Step]) -> list[Step]:
        """Ensure the steps provided are deep copied to avoid external change propagation.

        Parameters
        ----------
        value : list[Step]
            The list of steps assigned to the instance

        Returns
        -------
        list[Step]
            The deep-copied step list

        """
        return deepcopy(value)

    @property
    def pre_run(self) -> bool:
        """Return `True` if every step in this workplan is a pre-run step, as
        produced by `cstar workplan submit --pre-run`.

        Returns
        -------
        bool
        """
        return bool(self.steps) and all(step.pre_run for step in self.steps)

    @field_validator("compute_environment", mode="after")
    @classmethod
    def _check_compute_environment(cls, value: KeyValueStore) -> KeyValueStore:
        """Ensure a non-empty compute environment is well-formed.

        Parameters
        ----------
        value : KeyValueStore
            The compute environment assigned to the instance

        Raises
        ------
        ValueError
            If the compute environment contains unknown keys or invalid values.
        """
        # imported here: compute_environment depends on this module
        from cstar.orchestration.compute_environment import ComputeEnvironmentAdapter

        try:
            ComputeEnvironmentAdapter().adapt(value)
        except CstarExpectationFailed:
            pass
        except CstarAdaptationError as ex:
            raise ValueError(str(ex)) from ex
        return value

    @field_validator("runtime_vars", mode="after")
    @classmethod
    def _check_runtime_vars(cls, value: list[str]) -> list[str]:
        """Ensure no duplicate runtime vars are passed.

        Parameters
        ----------
        value : list[str]
            Variable names used at runtime
        """
        var_counter = Counter(value)
        most_common = var_counter.most_common(1)
        var_name, var_count = most_common[0] if most_common else ("", 0)

        if var_count > 1:
            msg = f"Duplicate runtime variables provided: {var_count} copies of {var_name}"
            raise ValueError(msg)

        return value

    @field_validator("steps", mode="after")
    @classmethod
    def _check_steps(cls, value: list[Step]) -> list[Step]:
        """Verify step names are unique.

        Parameters
        ----------
        value : list[Step]
            The steps in the workplan.
        """
        # use a map to avoid generating safe names repeatedly
        n2s = {s.name: s.safe_name for s in value}

        # identify all steps that resolve to a given safe name
        safe_name_map = {
            n2s[s.name]: [x.name for x in value if n2s[x.name] == n2s[s.name]]
            for s in value
        }

        if collisions := {k: v for k, v in safe_name_map.items() if len(v) > 1}:
            line_errors: list[str] = []
            for v in collisions.values():
                names = ", ".join(f"{x!r}" for x in v)
                line_errors.append(f"Name collision among: {names}.")

            msg = f"Step names must be unique. {' '.join(line_errors)}"
            raise ValueError(msg)

        return value

    @field_validator("runs", mode="after")
    @classmethod
    def _check_run_aliases(cls, value: dict[str, RunRef]) -> dict[str, RunRef]:
        """Verify run aliases are usable in a `<step>@<alias>` token.

        Parameters
        ----------
        value : dict[str, RunRef]
            The external runs keyed by alias.
        """
        bad = [
            alias
            for alias in value
            if not alias.strip()
            or any(c.isspace() for c in alias)
            or RUN_ALIAS_SEPARATOR in alias
        ]
        if bad:
            msg = (
                f"Invalid run alias(es): {bad}. Aliases must be non-empty and "
                f"contain no whitespace or {RUN_ALIAS_SEPARATOR!r}"
            )
            raise ValueError(msg)

        return value

    @model_validator(mode="after")
    def _check_dependencies(self) -> "Workplan":
        """Verify the entries named in dependencies are valid step references.

        Local entries must name a step of this workplan; external entries must
        use an alias declared in `runs`.
        """
        names = {step.name for step in self.steps}
        unknown: set[str] = set()
        undeclared: set[str] = set()

        for step in self.steps:
            for entry in step.depends_on:
                ref = StepRef.parse(entry)
                if not ref.is_external:
                    if ref.step not in names:
                        unknown.add(entry)
                elif ref.run not in self.runs:
                    undeclared.add(ref.run)

        if unknown:
            msg = f"Unknown dependency specified. No step(s) named: {unknown}"
            raise ValueError(msg)
        if undeclared:
            msg = (
                f"Dependencies use undeclared run alias(es): {sorted(undeclared)}. "
                f"Declared under `runs`: {sorted(self.runs)}"
            )
            raise ValueError(msg)

        return self

    @model_validator(mode="after")
    def _check_dependency_cycles(self) -> "Workplan":
        """Verify the step dependency graph contains no cycles.

        External dependencies are steps of another run and never part of a
        cycle, so only local dependencies are considered.
        """
        edges = [
            (entry, step.name)
            for step in self.steps
            for entry in step.depends_on
            if not StepRef.parse(entry).is_external
        ]
        graph = nx.DiGraph(edges)
        try:
            cycle = nx.find_cycle(graph)
        except nx.NetworkXNoCycle:
            return self

        names = " -> ".join([cycle[0][0], *(dst for _, dst in cycle)])
        msg = f"Dependency cycle detected: {names}"
        raise ValueError(msg)

    @model_validator(mode="after")
    def _check_deferred_blueprints(self) -> "Workplan":
        """Verify deferred blueprint references point at valid producer steps.

        A producer in an external run must use a declared alias; either kind
        of producer must be listed in the step's `depends_on`.
        """
        names = {step.name for step in self.steps}
        for step in self.steps:
            if not isinstance(step.blueprint_path, DeferredBlueprintRef):
                continue

            token = step.blueprint_path.from_step
            ref = StepRef.parse(token)

            if not ref.is_external and ref.step not in names:
                msg = (
                    f"Step {step.name!r} defers its blueprint to unknown step {token!r}"
                )
                raise ValueError(msg)
            if ref.is_external and ref.run not in self.runs:
                msg = (
                    f"Step {step.name!r} defers its blueprint to {token!r} but "
                    f"run alias {ref.run!r} is not declared under `runs` "
                    f"(declared: {sorted(self.runs)})"
                )
                raise ValueError(msg)
            if token not in step.depends_on:
                msg = (
                    f"Step {step.name!r} defers its blueprint to step "
                    f"{token!r} but does not list it in `depends_on`"
                )
                raise ValueError(msg)

        return self


class UserDefinedVariables(ConfiguredBaseModel):
    """A collection of key-value pairs that provides validation of the static
    keys specified at design time and dynamically configured keys at runtime.

    Verification checks:
    - report keys that are configured but not declared (e.g. extra configuration).
    - report keys that are declared but not configured (e.g. missing configuration).
    """

    keys: set[str] = Field(default_factory=set)
    """The set of valid keys available for runtime replacement."""
    mapping: Mapping[str, str] = Field(default_factory=dict)
    """Key-value pairs specifying the value to be used for a key replacement."""

    require_coverage: bool = Field(default=False, frozen=True)
    """Flag indicating if all available keys must be provided."""
    require_declaration: bool = Field(default=True, frozen=True)
    """Flag indicating if unknown keys should be treated as errors."""

    _unknown_keys: set[str] | None = PrivateAttr(None)
    """The set of keys that are configured but not declared."""
    _missing_keys: set[str] | None = PrivateAttr(None)
    """The set of keys that are declared but not configured."""
    _error: str | None = PrivateAttr(None)
    """An error message for the collection."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(str_strip_whitespace=True)
    """Configure the model to strip whitespace off inputs."""

    @property
    def unknown_keys(self) -> set[str]:
        """Return the set of keys that are configured but not declared.

        Returns
        -------
        set[str]
        """
        if self._unknown_keys is None:
            configured_keys = set(self.mapping.keys())
            self._unknown_keys = configured_keys.difference(self.keys)
        return self._unknown_keys

    @property
    def missing_keys(self) -> set[str]:
        """Return the set of keys that are declared but not configured.

        Returns
        -------
        set[str]
        """
        if self._missing_keys is None:
            configured_keys = set(self.mapping.keys())
            self._missing_keys = self.keys.difference(configured_keys)
        return self._missing_keys

    @property
    def error(self) -> str:
        """Generate the appropriate error message given the `require_xxx` settings.

        Returns
        -------
        str
            An error message when validation fails, otherwise an empty string.
        """
        if self._error is not None:
            return self._error

        unknown_msg = ""
        if self.require_declaration and self.unknown_keys:
            unknown_msg = ", ".join(self.unknown_keys)

        missing_msg = ""
        if self.require_coverage and self.missing_keys:
            missing_msg = ", ".join(self.missing_keys)

        self._error = ""

        err_prefix = "User-defined variables have"
        if unknown_msg and missing_msg:
            self._error = f"{err_prefix} unknown keys: {unknown_msg} and missing keys: {missing_msg}"

        if unknown_msg:
            self._error = f"{err_prefix} unknown keys: {unknown_msg}"

        if missing_msg:
            self._error = f"{err_prefix} missing keys: {missing_msg}"

        return self._error

    @model_validator(mode="after")
    def _ensure_keys(self) -> "UserDefinedVariables":
        """Validate the complete set of runtime variables as a unit.

        Returns
        -------
        UserDefinedVariables

        Raises
        ------
        ValueError
            - If an unknown variable is configured
            - If configured to require all variables
        """
        configured_keys = set(self.mapping.keys())
        self._unknown_keys = configured_keys.difference(self.keys)
        self._missing_keys = self.keys.difference(configured_keys)

        return self

    def __getitem__(self, key: str):
        try:
            return self.mapping[key]
        except KeyError as ex:
            csv = ", ".join(k for k in self.mapping)
            msg = f"Unable to resolve variable {key!r}. Available variables: {csv}"
            raise KeyError(msg) from ex


register_representer(WorkplanState, strenum_representer)
register_representer(BlueprintState, strenum_representer)
