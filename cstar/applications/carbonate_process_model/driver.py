"""Check and run carbonate-process-model in a child process of C-Star.

C-Star runs this file by its path, with ``python -P``, so that nothing beside it
shadows an import, and the model's fetched `src` directory goes first on the import
path. A child process lets one C-Star process check steps that pin different model
commits, and keeps a copy of the model installed in the environment from being used
by mistake. The file uses only the standard library and the model, never C-Star.

Usage: ``python -P driver.py <request.json> <result.json>``. The request holds:

- ``src``: the directory to import the model from;
- ``api_version``: the `API_VERSION` C-Star calls;
- ``folder``: the directory the blueprint's relative paths start from;
- ``blueprint``: the mapping to check;
- ``runs``: what to run once the check passes, each a mapping with the
  ``blueprint`` to simulate, the NetCDF ``path`` to write and the ``attrs`` to add.

The result always holds ``api_version`` (`null` when the model has none). When the
model does not import, it holds ``import_error`` instead; when the API version is
C-Star's, also ``problems`` (the model's check) and ``written`` (the files of
``runs``, written only when there are no problems). A failure while running exits
with a traceback on stderr and no result.
"""

import importlib
import json
import os
import sys
from pathlib import Path

MODULE = "carbonate_process_model.blueprint"
"""The model module C-Star calls."""


def main(request_path: str, result_path: str) -> None:
    """Answer one request from C-Star."""
    request = json.loads(Path(request_path).read_text())
    src = Path(request["src"]).resolve()
    sys.path.insert(0, str(src))

    result: dict[str, object] = {"api_version": None}
    try:
        model = importlib.import_module(MODULE)
    except Exception as ex:
        result["import_error"] = f"{type(ex).__name__}: {ex}"
        Path(result_path).write_text(json.dumps(result))
        return
    found = Path(model.__file__ or "").resolve()
    if not found.is_relative_to(src):
        result["import_error"] = f"{MODULE} was imported from {found}, not from {src}"
        Path(result_path).write_text(json.dumps(result))
        return

    result["api_version"] = getattr(model, "API_VERSION", None)
    if result["api_version"] != request["api_version"]:
        Path(result_path).write_text(json.dumps(result))
        return

    folder = Path(request["folder"])
    problems = [
        str(problem) for problem in model.check_blueprint(request["blueprint"], folder)
    ]
    result["problems"] = problems
    written: list[str] = []
    if not problems:
        for run in request["runs"]:
            ds = model.simulate(run["blueprint"], folder)
            ds.attrs.update(run["attrs"])
            path = Path(run["path"])
            partial = path.with_name(f".{path.name}.partial")
            try:
                ds.to_netcdf(partial)
                os.replace(partial, path)
            finally:
                partial.unlink(missing_ok=True)
            written.append(str(path))
    result["written"] = written
    Path(result_path).write_text(json.dumps(result))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
