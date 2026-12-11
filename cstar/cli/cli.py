import logging
import sys
import typing as t
from collections import Counter
from importlib.metadata import entry_points

import typer

from cstar.applications import *  # noqa: F403
from cstar.base.log import reserve_stdout
from cstar.cli.admin import app as app_admin
from cstar.cli.blueprint import ALIAS as ALIAS_BLUEPRINT
from cstar.cli.blueprint import app as app_blueprint
from cstar.cli.common import common_callback
from cstar.cli.environment import NAME as NAME_ENV
from cstar.cli.environment import app as app_env
from cstar.cli.forge import DEFAULT_WIZARD_PORT, launch_wizard
from cstar.cli.forge import app as app_forge
from cstar.cli.init import COMMAND_INIT, HELP_LONG, HELP_SHORT, init
from cstar.cli.run import NAME as NAME_RUN
from cstar.cli.run import app as app_run
from cstar.cli.skill import NAME as NAME_SKILL
from cstar.cli.skill import app as app_skill
from cstar.cli.system import NAME as NAME_SYSTEM
from cstar.cli.system import app as app_system
from cstar.cli.workplan import ALIAS as ALIAS_WORKPLAN
from cstar.cli.workplan import NAME as NAME_WORKPLAN
from cstar.cli.workplan import app as app_workplan

CLI_PLUGIN_GROUP = "cstar.cli"
"""Entry-point group third-party packages use to add `cstar <name> ...` subcommands."""

COMMAND_WIZARD = "wizard"
"""Name of the root command that launches the wizard (reserved against plugins)."""

MACHINE_FORMATS: t.Final[frozenset[str]] = frozenset({"json", "csv", "yaml"})
"""`--format` values a program reads from stdout: the log lines C-Star would
print there go to stderr when one is asked for."""

logger = logging.getLogger(__name__)


def asks_for_machine_format(argv: t.Sequence[str]) -> bool:
    """Whether a command line asks for output in one of `MACHINE_FORMATS`.

    Read from the raw arguments, before any command parses them, so that every
    command with a ``--format`` option keeps its stdout clean.

    Parameters
    ----------
    argv : Sequence[str]
        The arguments after the program name.

    Returns
    -------
    bool
    """
    for i, arg in enumerate(argv):
        if arg == "--":
            return False
        if arg.startswith("--format="):
            value = arg.partition("=")[2]
        elif arg == "--format" and i + 1 < len(argv):
            value = argv[i + 1]
        else:
            continue
        if value.lower() in MACHINE_FORMATS:
            return True
    return False


def wizard(
    ctx: typer.Context,
    port: int = typer.Option(DEFAULT_WIZARD_PORT, help="port for the voila web app"),
) -> None:
    """Launch the C-Star wizard (blueprint and workplan pages).

    Extra arguments are passed through to voila.
    """
    launch_wizard(ctx, port)


def attach_subcommands(app: typer.Typer) -> None:
    """Attach subcommands dynamically to the main typer app and configure
    the command callback to enable shared options.

    Core subcommands are attached first, then any third-party plugins
    discovered via the ``cstar.cli`` entry-point group.

    A subcommand's aliases are attached as additional names for the same app,
    hidden from ``--help`` (each sub-app advertises its own alias in its help
    text) but reserved against plugin names just like the primary name.
    """
    subcommands: list[tuple[typer.Typer, str, tuple[str, ...]]] = [
        (app_blueprint, "blueprint", (ALIAS_BLUEPRINT,)),
        (app_env, NAME_ENV, ()),
        (app_forge, "forge", ()),
        (app_workplan, NAME_WORKPLAN, (ALIAS_WORKPLAN,)),
        (app_run, NAME_RUN, ()),
        (app_admin, "admin", ()),
        (app_system, NAME_SYSTEM, ()),
        (app_skill, NAME_SKILL, ()),
    ]

    try:
        for command_app, command_name, aliases in subcommands:
            if command_app.registered_groups or command_app.registered_commands:
                app.add_typer(
                    command_app,
                    name=command_name,
                )
                for alias in aliases:
                    app.add_typer(command_app, name=alias, hidden=True)
    except Exception as ex:
        print(f"An error occurred while handling request: {ex}")

    app.command(
        name=COMMAND_WIZARD,
        context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    )(wizard)
    app.command(name=COMMAND_INIT, help=HELP_LONG, short_help=HELP_SHORT)(init)

    attach_plugin_subcommands(
        app,
        taken={name for _, name, _ in subcommands}
        | {COMMAND_WIZARD, COMMAND_INIT}
        | {alias for _, _, aliases in subcommands for alias in aliases},
    )


def attach_plugin_subcommands(app: typer.Typer, taken: set[str]) -> None:
    """Discover and attach third-party ``cstar.cli`` entry-point plugins.

    Never raises: a misbehaving plugin is skipped with a warning so it cannot
    break the core CLI, and a plugin whose name collides with a core
    subcommand (or an earlier plugin) is skipped so core commands cannot be
    shadowed through this path.
    """
    if plugins := set(entry_points(group=CLI_PLUGIN_GROUP)):
        c = Counter[str](name for name in taken)
        c.update(ep.name for ep in plugins)

        if conflicts := {k for k in c if c[k] > 1}:
            logger.warning(
                f"Name conflicts occurred for the plugins: {','.join(conflicts)}"
            )

        loadable = {ep for ep in plugins if ep.name not in conflicts}

        for ep in loadable:
            try:
                plugin_app = ep.load()
            except Exception:
                logger.warning(f"Plugin failed to import: {ep.name}")
            else:
                if isinstance(plugin_app, typer.Typer):
                    app.add_typer(plugin_app, name=ep.name)
                else:
                    logger.warning(
                        f"Ignoring plugin {ep.name!r}: expected typer.Typer, "
                        f"got {type(plugin_app).__name__}"
                    )


app = typer.Typer(
    callback=common_callback,
    help="The C-Star CLI enables command-line management and execution of C-Star workplans and blueprints.",
)
attach_subcommands(app)


def main() -> None:
    """Main entrypoint for the complete C-Star CLI."""
    if asks_for_machine_format(sys.argv[1:]):
        reserve_stdout()
    app()


if __name__ == "__main__":
    main()
