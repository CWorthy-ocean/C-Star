import typing as t

import typer

from cstar.base.deprecation import removal_message
from cstar.base.feature import ENV_FF_DEVELOPER_MODE, is_feature_enabled
from cstar.cli.run.verbs import NAME as NAME_RUN
from cstar.cli.run.verbs import RUN_LEVEL_VERBS
from cstar.cli.workplan.check import app as app_check
from cstar.cli.workplan.run import ALIAS as ALIAS_SUBMIT
from cstar.cli.workplan.run import COMMAND_SUBMIT
from cstar.cli.workplan.run import app as app_run

NAME: t.Final[str] = "workplan"
"""Name under which this subcommand tree is attached."""
ALIAS = "wp"
"""Short alias under which this subcommand tree is also attached."""

REMOVED_IN: t.Final[str] = "0.20.0"
"""Release that removed the spellings this group only refuses."""

app = typer.Typer(
    name=NAME,
    help=(
        f"Validate workplans and submit them. (alias: {ALIAS})\n\n"
        "To inspect or manage a run once it is submitted, use "
        "`cstar run <command>`."
    ),
)


def _refuse(name: str, replacement: str) -> None:
    """Register a hidden command that refuses `name` and names `replacement`.

    The command accepts and ignores any arguments and options, `--help` included,
    so the old form always reaches the refusal instead of a usage error.
    """

    def refuse(ctx: typer.Context) -> None:
        group = ctx.parent.info_name if ctx.parent else NAME
        typer.echo(
            removal_message(
                f"`cstar {group} {name}`", f"`{replacement}`", removed_in=REMOVED_IN
            ),
            err=True,
        )
        raise typer.Exit(2)

    app.command(
        name=name,
        hidden=True,
        context_settings={
            "allow_extra_args": True,
            "ignore_unknown_options": True,
            "help_option_names": [],
        },
    )(refuse)


app.add_typer(app_check)
app.add_typer(app_run)
for _verb in sorted(RUN_LEVEL_VERBS):
    _refuse(_verb, f"cstar {NAME_RUN} {_verb}")
_refuse(ALIAS_SUBMIT, f"cstar {NAME} {COMMAND_SUBMIT}")

if is_feature_enabled(ENV_FF_DEVELOPER_MODE):
    from cstar.cli.workplan.schemas import app as app_schemas

    app.add_typer(app_schemas)
