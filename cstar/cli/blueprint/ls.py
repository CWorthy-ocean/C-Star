import json
import typing as t
from datetime import UTC, datetime
from pathlib import Path

import typer
from pydantic import Field

from cstar.cli.common import console, exit_on_failure
from cstar.entrypoint.utils import (
    ARG_ALL,
    ARG_APPLICATION_HELP,
    ARG_APPLICATION_LONG,
    ARG_APPLICATION_SHORT,
    ARG_FORMAT,
    ARG_FORMAT_HELP,
)
from cstar.orchestration.models import ConfiguredBaseModel

if t.TYPE_CHECKING:
    from collections.abc import Iterable

    from rich.table import Table

app = typer.Typer()

ALIAS = "list"
"""Alternate name under which the `ls` command is also registered."""
HELP_SHORT = "List the blueprints in the catalog and those that runs emitted."
HELP_ALIASED = f"{HELP_SHORT} (alias: {ALIAS})"
HELP_LONG = f"""\
{HELP_ALIASED}

Lists the blueprints in the catalog, and the blueprints that Forge runs wrote
(the UCLA-ROMS blueprints, `B_<name>.yaml`). The status of a row that Forge
generated says how its Forge blueprint compares with the catalog: `current`
when the catalog entry is unchanged since the run, `changed` when the entry was
edited since or the run applied overrides, `uncataloged` when the Forge
blueprint is not in the catalog, and `unverified` when that cannot be checked,
for example because the blueprint was made before C-Star recorded where it came
from.

Besides the catalog, it looks in the `output/` directory of each standalone run
in `<data home>/blueprint_runs/forge/`, and in the output of the Forge steps of
the workplan runs tracked on this machine. With `{ARG_ALL}` it also scans the
run directories of the data home and the project's runs area for workplan runs
this machine does not track, such as runs kept only in the project area, and
says where each is kept. It cannot see a Forge blueprint outside the catalog
that was run with its own `working_dir`.

Use `{ARG_APPLICATION_SHORT} ucla_roms` to list just the ROMS blueprints.
"""

ARG_ALL_HELP: t.Final[str] = (
    "Also list the blueprints that the Forge steps of workplan runs not tracked on "
    "this machine wrote, from the run manifests in the data home and the "
    "project's runs area. Scans those directories."
)
"""The help of `--all`, which `cstar blueprint ls` gives its own meaning."""

FORMATS: t.TypeAlias = t.Literal["table", "json"]
"""Output format options."""

APPLICATION_STYLES: t.Final[tuple[str, ...]] = (
    "bold cyan",
    "bold magenta",
    "bold bright_blue",
)
"""The styles the table gives applications in turn, to tell them apart.

Green and yellow are left to the catalog and status cells, and plain blue is hard
to read on a dark background.
"""

CATALOG_STYLE: t.Final[str] = "green"
"""The style of the `from` cell of a catalog entry, to set it apart from a run's."""


class BlueprintListing(ConfiguredBaseModel):
    """A blueprint in the catalog, or one that a run emitted."""

    application: str
    """The application the blueprint is for."""

    name: str
    """The blueprint's name."""

    path: Path
    """The blueprint file."""

    catalog: str = Field(default="")
    """The label of the catalog store the blueprint is in; empty for an emitted one."""

    producer: str = Field(default="")
    """The name of the Forge blueprint that generated it; empty for a catalog entry."""

    status: str = Field(default="")
    """How the producer compares with the catalog; empty for a catalog entry."""

    generated_at: datetime | None = Field(default=None)
    """When it was generated, if it records a time."""

    run_id: str = Field(default="")
    """The workplan run that emitted it; empty for a catalog entry or a standalone run."""

    step: str = Field(default="")
    """The workplan step that emitted it; empty for a catalog entry or a standalone run."""

    where: str = Field(default="")
    """Where the workplan run is kept when this machine does not track it (e.g.
    `project`); empty otherwise."""

    @property
    def origin(self) -> str:
        """Where the blueprint came from, as the table says it.

        The producer is named only when it differs from the blueprint's own name,
        which Forge gives the blueprint it emits.
        """
        if self.catalog:
            return f"catalog ({self.catalog})"
        named = self.producer and self.producer != self.name
        if self.run_id:
            where = f"run {self.run_id}, step {self.step}"
            if self.where:
                where = f"{where}, {self.where}"
            return f"{where} (forge {self.producer})" if named else where
        return f"forge run of {self.producer}" if named else "forge run"

    @property
    def generated(self) -> str:
        """The generation time in local time, or empty."""
        moment = self.generated_at
        if moment is None:
            return ""
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        return moment.astimezone().strftime("%Y-%m-%d %H:%M")


def canonical_application_option(value: str) -> str:
    """Resolve the `--application` value to the application's current name.

    Parameters
    ----------
    value : str
        The application as the user typed it; empty for all applications.

    Returns
    -------
    str
        The current name of the application, or an empty string.

    Raises
    ------
    typer.BadParameter
        If the application is not registered.
    """
    from cstar.applications.core import get_application
    from cstar.base.application_names import canonical_application

    if not value:
        return value
    application = canonical_application(value)
    try:
        get_application(application)
    except ValueError as ex:
        raise typer.BadParameter(str(ex)) from ex
    return application


def application_styles(applications: "Iterable[str]") -> dict[str, str]:
    """Give each application its style in the table.

    Styles go to the applications in sorted order, so an application keeps its
    style as long as the same applications are listed.

    Parameters
    ----------
    applications : Iterable[str]
        The applications of every row, before any filter.

    Returns
    -------
    dict[str, str]
        The style of each application.
    """
    return {
        name: APPLICATION_STYLES[i % len(APPLICATION_STYLES)]
        for i, name in enumerate(sorted(set(applications)))
    }


def _table(rows: list[BlueprintListing], styles: dict[str, str]) -> "Table":
    from rich.table import Column, Table
    from rich.text import Text

    from cstar.catalog.outputs import OutputStatus

    # green for a blueprint in step with its catalog entry, yellow for one that
    # has drifted from it; the other statuses stay plain
    status_styles: dict[str, str] = {
        OutputStatus.CURRENT: "green",
        OutputStatus.CHANGED: "yellow",
    }

    # names, run-ids and paths have few spaces to wrap at: fold them rather than
    # cut them short, and give the path, which the reader copies, the most room
    table = Table(
        Column("application", no_wrap=True),
        Column("name", overflow="fold", ratio=2),
        Column("from", overflow="fold", ratio=2),
        Column("status", no_wrap=True),
        Column("generated", no_wrap=True),
        Column("path", overflow="fold", ratio=4),
        row_styles=["", "dim"],
        expand=True,
    )
    # Text cells, not strings: rich would read a `[...]` in a name or path as markup
    for row in rows:
        table.add_row(
            Text(row.application, style=styles.get(row.application, "")),
            Text(row.name),
            Text(row.origin, style=CATALOG_STYLE if row.catalog else ""),
            Text(row.status, style=status_styles.get(row.status, "")),
            Text(row.generated),
            Text(str(row.path)),
        )
    return table


@app.command(name="ls", help=HELP_LONG, short_help=HELP_ALIASED)
def ls_blueprints(
    application: t.Annotated[
        str,
        typer.Option(
            ARG_APPLICATION_LONG,
            ARG_APPLICATION_SHORT,
            help=ARG_APPLICATION_HELP,
            callback=canonical_application_option,
        ),
    ] = "",
    format: t.Annotated[
        FORMATS,
        typer.Option(ARG_FORMAT, help=ARG_FORMAT_HELP),
    ] = "table",
    all_runs: t.Annotated[bool, typer.Option(ARG_ALL, help=ARG_ALL_HELP)] = False,
) -> None:
    """List the blueprints in the catalog and those that runs emitted."""
    import asyncio

    from cstar.applications.forge.blueprint import DEFAULT_APPLICATION as FORGE
    from cstar.base.application_names import canonical_application
    from cstar.catalog.domain_catalog import default_catalog_stack
    from cstar.catalog.outputs import find_blueprint_outputs

    with exit_on_failure():
        catalog = default_catalog_stack()
        rows = [
            BlueprintListing(
                application=canonical_application(app_name),
                name=name,
                path=catalog.blueprint_path(app_name, name),
                catalog=catalog.blueprint_source(app_name, name),
            )
            for app_name in catalog.blueprint_applications
            for name in catalog.blueprint_names(app_name)
        ]
        # Forge is the only application that emits a blueprint.
        rows.extend(
            BlueprintListing(
                application=o.application,
                name=o.name,
                path=o.path,
                producer=o.producer.name,
                status=o.status.value,
                generated_at=o.generated_at,
                run_id=o.run_id,
                step=o.step,
                where=o.where,
            )
            for o in asyncio.run(
                find_blueprint_outputs(catalog, FORGE, untracked=all_runs)
            )
        )

    # styles from every row, so filtering keeps an application's style
    styles = application_styles(row.application for row in rows)
    rows = sorted(
        (row for row in rows if not application or row.application == application),
        key=lambda row: row.application,
    )

    if format == "json":
        typer.echo(json.dumps([r.model_dump(mode="json") for r in rows], indent=2))
    elif not rows:
        typer.echo("No blueprints found.")
    else:
        console.print(_table(rows, styles))


# `list` is an alias for `ls`: the same command under a second name, hidden
# from `--help` so the listing shows a single entry.
app.command(name=ALIAS, hidden=True, help=HELP_SHORT)(ls_blueprints)
