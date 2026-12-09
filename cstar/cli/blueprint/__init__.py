import typer

from cstar.base.feature import (
    ENV_FF_DEVELOPER_MODE,
    is_feature_enabled,
)
from cstar.cli.blueprint.check import app as app_check
from cstar.cli.blueprint.ls import app as app_ls
from cstar.cli.blueprint.migrate import app as app_migrate
from cstar.cli.blueprint.pin import app as app_pin
from cstar.cli.blueprint.run import app as app_run
from cstar.cli.blueprint.submit import app as app_submit

ALIAS = "bp"
"""Short alias under which this subcommand tree is also attached."""

app = typer.Typer(
    name="blueprint",
    help=f"Perform the validation and execution of blueprints. (alias: {ALIAS})",
)

app.add_typer(app_run)
app.add_typer(app_submit)
app.add_typer(app_check)
app.add_typer(app_ls)
app.add_typer(app_migrate)
app.add_typer(app_pin)

if is_feature_enabled(ENV_FF_DEVELOPER_MODE):
    from cstar.cli.blueprint.schemas import app as app_schemas

    app.add_typer(app_schemas)
