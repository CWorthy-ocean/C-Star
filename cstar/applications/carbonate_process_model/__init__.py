"""The ``carbonate_process_model`` application (experimental): run the box or the
water column of carbonate-process-model from a blueprint, and write its results as
NetCDF.

`blueprint` holds the blueprint, the model's own format plus C-Star's keys; `fetch`
fetches the pinned model commit into C-Star's cache; `model` calls the model's check
and run in a child process that runs `driver`; and `app` runs a step and registers
the application.

The application is experimental: its blueprint and behavior may change in any
release without a deprecation period, and every check, submit and run warns so. A
breaking change bumps the schema's major version with no ``SchemaAdapter``, so a
blueprint of the older major is refused with the steps to update it by hand.
"""

from cstar.applications.carbonate_process_model import app as app
