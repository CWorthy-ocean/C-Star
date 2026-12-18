"""The ``carbonate_process_model`` blueprint: the model's own format plus C-Star's keys.

carbonate-process-model reads a run from one YAML file with the sections listed in
`MODEL_SECTIONS`. C-Star adopts that format, so one file runs under both
``python -m carbonate_process_model.blueprint`` and ``cstar blueprint run``. C-Star
names the sections but leaves what they hold to the model's own check, which
``cstar blueprint check`` runs before any job is queued.
"""

import re
import typing as t

from pydantic import AfterValidator, Field

from cstar.orchestration.models import (
    Blueprint,
    CodeRepository,
    ComputeNeeds,
    RemoteCodeRepository,
)

APP_NAME: t.Final[str] = "carbonate_process_model"
"""The unique identifier for the carbonate-process-model application type."""

MODEL_SECTIONS: t.Final[tuple[str, ...]] = (
    "engine",
    "box",
    "column",
    "water_column",
    "forcing",
    "doses",
    "particles",
    "minerals",
    "run",
)
"""The blueprint sections the model reads, in the order the model documents them."""

MODEL_IDENTITY_KEYS: t.Final[tuple[str, ...]] = ("application", "name", "description")
"""The common blueprint keys the model reads besides its sections."""

DOSES_SECTION: t.Final[str] = "doses"
"""The section the no-dose baseline leaves out."""

FULL_COMMIT: t.Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}")
"""A full, lowercase git commit hash."""


def _pinned_commit(repo: CodeRepository) -> CodeRepository:
    """Require the full hash of one commit, the only stable reference the model has."""
    if repo.branch or not FULL_COMMIT.fullmatch(repo.commit):
        msg = (
            "code needs `commit`, the full 40-character hash of a model commit (as "
            "`git rev-parse HEAD` prints it). The model has no tags, and C-Star does "
            "not follow a branch."
        )
        raise ValueError(msg)
    if repo.filter is not None:
        msg = "code.filter is not used: C-Star fetches the model's `src` directory"
        raise ValueError(msg)
    return repo


PinnedCodeRepository: t.TypeAlias = t.Annotated[
    RemoteCodeRepository, AfterValidator(_pinned_commit)
]
"""A remote repository and the full hash of the commit to run."""


class CarbonateProcessModelBlueprint(Blueprint):
    """An experimental blueprint running carbonate-process-model's box or water column."""

    application: str = Field(default=APP_NAME)
    """The application identifier."""
    schema_version: str = Field(default="1.0.0")
    """The current schema version for this blueprint."""
    code: PinnedCodeRepository
    """The model repository and the full hash of the commit to run; C-Star fetches
    its `src` directory into its cache."""
    engine: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the chemistry solver, `name` and its arguments."""
    box: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the box model's arguments. Give `box` or `column`."""
    column: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the water column model's arguments. Give `box` or `column`."""
    water_column: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the starting water and mixing of a column, read from one
    column of ROMS-MARBL output."""
    forcing: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: an hourly forcing file."""
    doses: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the alkalinity doses, by label."""
    particles: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the size-resolved particles, with `populations` by name."""
    minerals: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: single-size minerals of a box, by mineral."""
    run: dict[str, t.Any] | None = Field(default=None)
    """Read by the model: the arguments of the model's run, such as `days`."""
    baseline: bool = Field(default=False)
    """Also run the blueprint with its doses removed, the no-dose twin of the run,
    into `output/<name>.baseline.nc`."""
    output: dict[str, t.Any] | None = Field(default=None)
    """Ignored, with a warning: the model's own command line writes here, and C-Star
    writes to the step's `output` directory."""

    @property
    def compute_needs(self) -> ComputeNeeds:
        """One process on one node."""
        return ComputeNeeds(tasks=1, single_node=True)

    def model_mapping(self, *, doses: bool = True) -> dict[str, t.Any]:
        """Return the blueprint as the model reads it.

        The model's sections that are set, with `application`, `name` and
        `description`. C-Star's own keys, `code` and `output` are left out.

        Parameters
        ----------
        doses : bool
            Whether to keep the `doses` section; `False` gives the no-dose baseline.

        Returns
        -------
        dict[str, Any]
            A JSON-able mapping.
        """
        keys = [
            *MODEL_IDENTITY_KEYS,
            *(name for name in MODEL_SECTIONS if doses or name != DOSES_SECTION),
        ]
        dumped = self.model_dump(mode="json")
        return {key: dumped[key] for key in keys if dumped.get(key) is not None}
