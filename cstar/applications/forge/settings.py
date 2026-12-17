"""
ROMS Configuration Template Renderer

This module provides functionality to render ROMS configuration files
from Jinja2 templates using a settings dictionary, and to write the
Fortran namelist file (namelist.nml) used by the new ROMS input system.
"""

import shutil
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from jinja2 import Environment, FileSystemLoader, meta, nodes, select_autoescape

from cstar.applications.forge.namelist_model import (
    build_namelist,
    run_time_settings_for_ref,
)

if TYPE_CHECKING:
    from cstar.roms.namelist import RomsNamelistBase


def _fortran_cdr_file_decl(path: Any, max_line_len: int = 72) -> str:
    """
    Emit ``character(len=...) :: cdr_file = '...'`` for ROMS ``cdr_frc.opt``.

    Long paths are split for Fortran 77 fixed form: lines that continue end with the
    ``//`` concatenation operator; the next line is a continuation with a non-blank
    character in column 6 (here ``&``). No end-of-line ``&`` is used—only column 6 on
    the following line. No physical line exceeds *max_line_len* (default 72). The first
    line opens the literal (``= '...``) before any ``//``; embedded ``'`` in paths are
    doubled per Fortran rules.
    """
    raw = str(path)
    esc = raw.replace("'", "''")
    # Keep a one-character safety buffer to preserve historical behavior and
    # avoid edge-case truncation in downstream Fortran usage.
    n = len(raw) + 1
    prefix = f"      character(len={n}) :: cdr_file = '"
    single = prefix + esc + "'"
    if len(single) <= max_line_len:
        return single

    # First line must open the string literal before any trailing & (not ``= &`` with no quote).
    # F77: end with ``' //`` only; continuation is column 6 on the next line, not ``&`` here.
    tail_first_cont = "' //"
    max0 = max_line_len - len(prefix) - len(tail_first_cont)
    max0 = max(max0, 1)

    # Continuation lines: "     &         'CHUNK' //" (≤72 cols) or "... 'CHUNK'" (last).
    cont = "     &         '"
    tail_mid = "' //"
    tail_end = "'"
    max_chunk = max_line_len - len(cont) - len(tail_mid)
    max_chunk = max(max_chunk, 8)

    lines: list[str] = []
    ch0 = esc[:max0]
    i = len(ch0)
    lines.append(f"{prefix}{ch0}{tail_first_cont}")

    while i < len(esc):
        take = min(max_chunk, len(esc) - i)
        ch = esc[i : i + take]
        i += take
        if i >= len(esc):
            lines.append(f"{cont}{ch}{tail_end}")
        else:
            lines.append(f"{cont}{ch}{tail_mid}")
    return "\n".join(lines)


def _static_nested_keys(parsed_ast: Any, name: str) -> tuple[set[str], bool]:
    """
    Collect the attribute/item names a template statically accesses on *name*
    (``name.attr`` or ``name['attr']``).

    Returns ``(attrs, has_dynamic_access)``. *has_dynamic_access* is True when
    the template also uses *name* in a way whose keys cannot be determined
    statically (a non-literal subscript, or the bare object passed to a loop,
    filter, or function), in which case consumption checks must be skipped.
    """
    attrs: set[str] = set()
    access_count = 0
    dynamic = False
    for node in parsed_ast.find_all((nodes.Getattr, nodes.Getitem)):
        target = node.node
        if not (isinstance(target, nodes.Name) and target.name == name):
            continue
        access_count += 1
        if isinstance(node, nodes.Getattr):
            attrs.add(node.attr)
        elif isinstance(node.arg, nodes.Const) and isinstance(node.arg.value, str):
            attrs.add(node.arg.value)
        else:
            dynamic = True
    # Bare uses of the name (loop/filter/function operand) outnumber the
    # attribute accesses wrapping it: keys are consumed opaquely.
    bare_uses = sum(
        1 for n in parsed_ast.find_all(nodes.Name) if n.name == name and n.ctx == "load"
    )
    if bare_uses > access_count:
        dynamic = True
    return attrs, dynamic


def render_roms_settings(
    template_files: list[str],
    template_dir: str | Path,
    settings_dict: dict[str, Any],
    code_output_dir: str | Path,
    n_tracers: int | None = None,
) -> dict[str, Any]:
    """
    Render ROMS configuration files from Jinja2 templates.

    Accepts a list of template files, a settings dictionary, and an output directory.
    Loops over the template files, applies templating with the settings context,
    and writes the resulting files to the output directory.

    Args:
        template_files: List of template file names (with .j2 extension)
        template_dir: Directory containing Jinja2 template files
        settings_dict: Final merged settings dictionary for template rendering
        code_output_dir: Directory where rendered files will be saved

    Returns:
        Dictionary with "location" (absolute path to code_output_dir) and "filter"
        (dict with "files" list of rendered/copied file names)
    """
    # Convert paths to Path objects
    template_dir = Path(template_dir)
    code_output_dir = Path(code_output_dir)

    # Validate template directory exists
    if not template_dir.exists():
        raise FileNotFoundError(f"Template directory does not exist: {template_dir}")
    if not template_dir.is_dir():
        raise ValueError(f"Template path is not a directory: {template_dir}")

    # Ensure output directory is empty or doesn't exist
    if not code_output_dir.exists():
        raise FileNotFoundError(f"Output directory does not exist: {code_output_dir}")
    if not code_output_dir.is_dir():
        raise ValueError(f"Output path is not a directory: {code_output_dir}")

    # Validate that every .j2 template has a corresponding settings_dict entry
    # and that every settings_dict entry has a corresponding .j2 template
    template_keys = set()
    for template_file in template_files:
        if template_file.endswith(".j2"):
            # Extract the key from template filename
            # First try the entire base name (e.g., "<name>.j2" -> "<name>")
            # If that doesn't exist in settings_dict, try the part before the last dot (e.g., "cppdefs.opt.j2" -> "cppdefs")
            base_name = template_file[:-3]  # Remove .j2
            # Check if the entire base name exists as a key in settings_dict
            if settings_dict and base_name in settings_dict:
                key = base_name
            else:
                # Fall back to the part before the last dot
                key = base_name.rsplit(".", 1)[0] if "." in base_name else base_name
            template_keys.add(key)

    # Get settings_dict keys (top-level keys)
    settings_keys = set(settings_dict.keys()) if settings_dict else set()

    # Check for templates without settings_dict entries
    missing_settings = template_keys - settings_keys
    if missing_settings:
        raise ValueError(
            f"Template files without corresponding settings_dict entries: {sorted(missing_settings)}. "
            f"Template files: {sorted([f for f in template_files if f.endswith('.j2')])}, "
            f"Settings keys: {sorted(settings_keys)}"
        )

    # Validate nested structure: check that template variables match settings_dict structure
    # Create a temporary environment for parsing templates (must register the same filters as
    # ROMSTemplateRenderer or parse() raises TemplateAssertionError for custom filters).
    temp_env = Environment(loader=FileSystemLoader(str(template_dir)))
    _attach_roms_jinja_filters(temp_env)

    for template_file in template_files:
        if not template_file.endswith(".j2"):
            continue  # Skip non-template files

        # Extract the key from template filename
        # First try the entire base name (e.g., "<name>.j2" -> "<name>")
        # If that doesn't exist in settings_dict, try the part before the last dot (e.g., "cppdefs.opt.j2" -> "cppdefs")
        base_name = template_file[:-3]  # Remove .j2
        # Check if the entire base name exists as a key in settings_dict
        if settings_dict and base_name in settings_dict:
            key = base_name
        else:
            # Fall back to the part before the last dot
            key = base_name.rsplit(".", 1)[0] if "." in base_name else base_name

        if key not in settings_dict:
            continue  # Already caught by earlier validation

        # Read template file and parse it
        template_path = template_dir / template_file
        if not template_path.exists():
            continue  # Already caught by earlier validation

        try:
            # Parse template and find undeclared variables using Jinja2's meta API
            template_source = temp_env.loader.get_source(temp_env, template_file)[0]
            parsed_ast = temp_env.parse(template_source)
            template_vars = meta.find_undeclared_variables(parsed_ast)
        except Exception as e:
            raise ValueError(f"Failed to parse template '{template_file}': {e}")

        # Get nested keys from settings_dict
        settings_value = settings_dict[key]
        if not isinstance(settings_value, dict):
            raise ValueError(
                f"Settings_dict['{key}'] must be a dictionary, but got {type(settings_value).__name__}. "
                f"Template file: {template_file}"
            )

        settings_nested_keys = set(settings_value.keys())

        # Exclude 'nt' from template_vars since it's added dynamically during rendering
        # 'nt' is a special variable for number of tracers, not part of settings_dict
        template_vars_to_check = template_vars - {"nt"}

        # If key matches base_name (full match case), template_vars should match settings_nested_keys directly
        # Otherwise (partial match case), template_vars should contain the key itself
        if key == base_name:
            # Full match case: template variables like {{ section.field }} -> 'section' should match settings_dict[key].keys()
            # Check for template variables without settings_dict entries
            missing_nested_settings = template_vars_to_check - settings_nested_keys
            if missing_nested_settings:
                raise ValueError(
                    f"Template '{template_file}' references variables without corresponding settings_dict entries: "
                    f"{sorted(missing_nested_settings)}. "
                    f"Template variables: {sorted(template_vars_to_check)}, "
                    f"Settings_dict['{key}'] keys: {sorted(settings_nested_keys)}"
                )

            # Check for settings_dict entries without template variables
            missing_nested_template_vars = settings_nested_keys - template_vars_to_check
            if missing_nested_template_vars:
                raise ValueError(
                    f"Settings_dict['{key}'] contains keys without corresponding template variables in '{template_file}': "
                    f"{sorted(missing_nested_template_vars)}. "
                    f"Template variables: {sorted(template_vars_to_check)}, "
                    f"Settings_dict['{key}'] keys: {sorted(settings_nested_keys)}"
                )
        else:
            # Partial match case: template variables like {{ bgc.wrt_his }} -> 'bgc'
            # We expect 'bgc' to be in template_vars, and settings_dict['bgc'] should exist
            if key not in template_vars:
                raise ValueError(
                    f"Template '{template_file}' does not reference '{key}' but settings_dict expects it. "
                    f"Template variables: {sorted(template_vars)}"
                )

            # Every settings key must be consumed by the template; a key the
            # template never references would otherwise render silently without
            # effect (e.g. cppdefs.auto_tiling against a template staged from a
            # commit that predates the flag). The reverse is allowed: templates
            # may reference attrs absent from settings (undefined -> falsy).
            template_attrs, has_dynamic_access = _static_nested_keys(parsed_ast, key)
            if not has_dynamic_access:
                unconsumed = settings_nested_keys - template_attrs
                if unconsumed:
                    raise ValueError(
                        f"Settings_dict['{key}'] contains keys that template '{template_file}' "
                        f"never references: {sorted(unconsumed)}. "
                        f"Template accesses: {sorted(template_attrs)}. "
                        f"The staged template may predate the settings schema -- check the "
                        f"blueprint's templates commit pin."
                    )

    # Initialize renderer
    renderer = ROMSTemplateRenderer(template_dir=str(template_dir))

    # Track rendered/copied files
    rendered_files = []

    # Loop over template files and render each one
    for template_file in template_files:
        # Check if template file exists
        template_path = template_dir / template_file
        if not template_path.exists():
            raise FileNotFoundError(f"Template file not found: {template_path}")

        if template_file.endswith(".j2"):
            # Render template file (remove .j2 extension for output filename)
            output_name = template_file.replace(".j2", "")
            output_path = code_output_dir / output_name

            # Extract the key from template filename for context
            base_name = template_file[:-3]  # Remove .j2
            # Check if the entire base name exists as a key in settings_dict
            if settings_dict and base_name in settings_dict:
                key = base_name
            else:
                # Fall back to the part before the last dot
                key = base_name.rsplit(".", 1)[0] if "." in base_name else base_name

            # Get the context for this template
            # - Full match case (key == base_name): use nested dict (e.g., "<name>.j2" -> settings_dict["<name>"])
            # - Partial match case (key != base_name): use full settings_dict (e.g., cppdefs.opt.j2 uses {{ cppdefs.obc_west }})
            if key == base_name and key in settings_dict:
                # Full match: template uses variables like {{ title.casename }}, context is the nested dict
                context = settings_dict[key].copy()
            else:
                # Partial match: template uses variables like {{ bgc.wrt_his }}, context needs bgc at top level
                context = settings_dict.copy()

            # Add n_tracers to context if provided
            if n_tracers is not None:
                context["nt"] = n_tracers
            content = renderer.render_template(template_file, context)

            with open(output_path, "w") as f:
                f.write(content)

            rendered_files.append(output_name)
        else:
            # Copy non-template file directly
            output_path = code_output_dir / template_file
            shutil.copy2(template_path, output_path)

            rendered_files.append(template_file)

    # Return dictionary with location and filter
    return {
        "location": str(code_output_dir.resolve()),
        "branch": "na",
        "filter": {"files": sorted(rendered_files)},
    }


class ROMSTemplateRenderer:
    """Renderer for ROMS configuration files from Jinja2 templates."""

    def __init__(self, template_dir: str | Path):
        """
        Initialize the template renderer.

        Args:
            template_dir: Directory containing Jinja2 template files (.j2)
        """
        self.template_dir = Path(template_dir)
        self.env = Environment(
            loader=FileSystemLoader(str(self.template_dir)),
            autoescape=select_autoescape(["html", "xml"]),
            trim_blocks=True,
            lstrip_blocks=True,
        )
        _attach_roms_jinja_filters(self.env)

    @staticmethod
    def _fortran_bool(value: bool) -> str:
        """
        Convert Python boolean to Fortran boolean string.

        Args:
            value: Python boolean value

        Returns:
            Fortran boolean string ('.true.' or '.false.')
        """
        return ".true." if value else ".false."

    def render_template(self, template_name: str, context: dict[str, Any]) -> str:
        """
        Render a single template with the given context.

        Args:
            template_name: Name of the template file (with .j2 extension)
            context: Configuration dictionary for template rendering

        Returns:
            Rendered template content as string
        """
        template = self.env.get_template(template_name)
        return template.render(**context)


def _attach_roms_jinja_filters(env: Environment) -> None:
    """Register ROMS Fortran Jinja filters on *env* (renderer and parse-time temp env)."""
    env.filters["lower"] = ROMSTemplateRenderer._fortran_bool
    env.filters["fort_cdr_file_decl"] = _fortran_cdr_file_decl


def write_roms_namelist(
    settings_run_time: dict[str, Any],
    output_dir: str | Path,
    n_tracers: int,
    roms_ref: str | None = None,
    cppdefs: Mapping[str, Any] | None = None,
    reader: "type[RomsNamelistBase] | None" = None,
) -> None:
    """
    Write the ROMS Fortran namelist file (``<output_dir>/namelist.nml``) from
    the run-time settings dict.

    Thin wrapper over the Pydantic model API: validates ``settings_run_time``
    into the run-time settings class matching ``roms_ref`` (see
    :func:`~cstar.applications.forge.namelist_model.run_time_settings_for_ref`),
    transforms it to a :class:`~cstar.roms.namelist.RomsNamelistBase` subclass
    via :func:`~cstar.applications.forge.namelist_model.build_namelist`, and writes it
    with ``f90nml``. (``cppdefs.opt`` is produced separately via
    :func:`render_roms_settings`.)

    Parameters
    ----------
    settings_run_time : dict
        Fully merged run-time settings (every namelist section as a top-level
        key). Validated against the selected run-time settings class — a
        missing or mistyped field raises ``pydantic.ValidationError``.
    output_dir : str or Path
        Directory to write ``namelist.nml`` into (must already exist).
    n_tracers : int
        Total tracers (temp + salt + passive + bgc + CDR, see
        :func:`~cstar.applications.forge.namelist_model.n_tracers_from_param`);
        used to expand scalar mixing/diffusion defaults into per-tracer arrays
        (``akt_bak``, ``tnu2``).
    roms_ref : str or None
        The ucla-roms git ref (tag, branch, or commit hash) the blueprint's
        code is pinned to; selects the namelist schema variant. ``None``
        (default) preserves the legacy (< 0.4.0) schema.
    cppdefs : Mapping or None
        Forge's ``cppdefs`` section. Releases without ``cppdefs.opt`` (ucla-roms
        >= 0.17.0) take its settings from the namelist and require it; older
        releases ignore it.
    reader : type[RomsNamelistBase] or None
        The namelist schema of the model that runs it, when that is not the one
        ``roms_ref`` selects (the GPU model): a key it does not model is left out
        (:meth:`~cstar.roms.namelist.RomsNamelistBase.write`).
    """
    rt = run_time_settings_for_ref(roms_ref).model_validate(settings_run_time)
    build_namelist(rt, n_tracers, cppdefs).write(
        Path(output_dir) / "namelist.nml", reader
    )
