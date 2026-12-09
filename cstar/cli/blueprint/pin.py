import typing as t
from pathlib import Path

import typer
import yaml
from pydantic import ValidationError

from cstar.applications.core import get_application
from cstar.cli.common import format_validation_errors
from cstar.entrypoint.utils import ARG_CLOBBER, ARG_ROMS_TOOLS, ARG_ROMS_TOOLS_HELP
from cstar.execution.file_system import write_bytes_atomic
from cstar.orchestration.models import BlueprintCore
from cstar.orchestration.serialization import validate_serialized_entity

app = typer.Typer()

COMMAND_PIN: t.Final[str] = "pin"
"""Name of the command that records a roms-tools version in a Forge blueprint."""


@app.command(
    name=COMMAND_PIN,
    help="Record the roms-tools version in a Forge blueprint file.",
)
def pin(
    path: t.Annotated[Path, typer.Argument(help="Path to a Forge blueprint file.")],
    roms_tools: t.Annotated[
        str | None,
        typer.Option(ARG_ROMS_TOOLS, metavar="VERSION", help=ARG_ROMS_TOOLS_HELP),
    ] = None,
) -> None:
    """Record the installed roms-tools version, or the one given, in a blueprint.

    The version is written to ``code.roms_tools.version`` and the file's
    provenance is stamped as written by this command. Everything else in the file,
    relative ``location`` values included, is kept as written. A blueprint already
    pinned to that version is left untouched.

    Parameters
    ----------
    path : Path
        The blueprint file to rewrite.
    roms_tools : str | None
        The version to record; the installed roms-tools version when omitted.

    Raises
    ------
    typer.BadParameter
        If the file is missing or is not a valid blueprint.
    typer.Exit
        If the blueprint is not a Forge blueprint, no usable version is
        available, or the version is invalid.
    """
    # Forge modules load pandas, xarray and roms-tools, which other commands never need
    from cstar.applications.forge.blueprint import ForgeBlueprint, PackagePin
    from cstar.applications.forge.stack import (
        PIN_COMMAND,
        installed_roms_tools,
        is_development_build,
        public_version,
    )

    if not path.is_file():
        raise typer.BadParameter(f"Blueprint file {str(path)!r} not found.")

    result = validate_serialized_entity(str(path), BlueprintCore)
    if result.item is None:
        raise typer.BadParameter(result.error_msg)

    application = result.item.application
    if not issubclass(get_application(application).blueprint, ForgeBlueprint):
        typer.echo(
            f"Blueprint `{result.item.name}` is a {application} blueprint; only "
            "Forge blueprints pin a roms-tools version.",
            err=True,
        )
        raise typer.Exit(1)

    # not ForgeBlueprint.from_yaml: it anchors relative locations to absolute paths,
    # and the rewritten file must keep them as written
    try:
        blueprint = ForgeBlueprint.from_yaml_data(yaml.safe_load(path.read_text()))
    except ValidationError as ex:
        raise typer.BadParameter(format_validation_errors(ex)) from ex

    if problem := blueprint.integrity_problem():
        typer.echo(f"Warning: {problem}", err=True)

    installed = installed_roms_tools()
    version = roms_tools
    if version is None:
        if installed is None:
            typer.echo(
                f"roms-tools is not installed; pass {ARG_ROMS_TOOLS} VERSION to name "
                "the version to record.",
                err=True,
            )
            raise typer.Exit(1)
        try:
            version = public_version(installed)
        except ValueError:
            typer.echo(
                f"The installed roms-tools version {installed!r} is not a PEP 440 "
                f"version; pass {ARG_ROMS_TOOLS} VERSION to name the version to "
                "record.",
                err=True,
            )
            raise typer.Exit(1) from None

    try:
        new_pin = PackagePin(version=version)
    except ValidationError as ex:
        typer.echo(
            f"Invalid {ARG_ROMS_TOOLS} value {version!r}: {format_validation_errors(ex)}",
            err=True,
        )
        raise typer.Exit(1) from ex

    old_pin = blueprint.code.roms_tools
    if old_pin is not None and old_pin.version == new_pin.version:
        typer.echo(
            f"Blueprint `{blueprint.name}` is already pinned to roms-tools "
            f"{new_pin.version}."
        )
        return

    updated_code = blueprint.code.model_copy(update={"roms_tools": new_pin})
    updated = blueprint.model_copy(update={"code": updated_code})
    updated = updated.stamp_provenance(PIN_COMMAND)
    write_bytes_atomic(path, updated.to_yaml_str().encode())

    was = f"was {old_pin.version}" if old_pin else "was not pinned"
    typer.echo(
        f"Pinned blueprint `{blueprint.name}` to roms-tools {new_pin.version} ({was})."
    )
    typer.echo(
        "Forge inputs generated from it may change; a run whose Forge step already "
        f"finished needs {ARG_CLOBBER} for that step to regenerate them."
    )
    if roms_tools is None and installed is not None and is_development_build(installed):
        typer.echo(
            f"Warning: roms-tools {installed} is a development build; the pin records "
            f"its public version {new_pin.version} and cannot reproduce the build "
            "exactly.",
            err=True,
        )
