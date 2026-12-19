"""Tier 3: the nesting + upscaling example run with CDR-LiTE tracers and no MARBL.

This is ``docs/tutorials/nesting_upscaling_tiny/workplan.yaml`` with ucla-roms 0.17.0 or
later and every ROMS build without MARBL. It tests that the child's CDR-LiTE export reaches
the parent: the child writes ``<tracer>_add_<side>`` for its CDR-LiTE tracers (a run
without MARBL has no ``ALK_add_*`` or ``DIC_add_*``), the upscaler finds the boundaries
from ``h_<side>`` and names the tracer columns of ``upscaled_cdr.nc``, and ``parent_up``
reads that file into its own CDR-LiTE tracers.

The three Forge blueprints are resolved again, not copied from the example, so the example's
geometry, dates, names, output settings and run-time overrides are read from its committed
blueprints and the rest follows the bundled 0.18 ModelSpec: settings the ModelSpec owns
(``calc_pflx``, ``pio_stride``, ``implicit_fs``, ``tracer_advection``) differ from the
example's. They are resolved again because ``bgc_mode`` decides compile-time settings, MARBL
sections and tracer counts, which workplan ``blueprint_overrides`` do not re-resolve.

- ``forge_parent`` is ``bgc_mode: none``. A ``cdr_lite`` build needs an active CDR forcing,
  which the parent does not have. Passive and CDR tracers may be absent from the initial and
  boundary files, and start at zero (ucla-roms 0.17.0 and later), so the child needs nothing
  CDR from the parent.
- ``forge_child`` is ``bgc_mode: cdr_lite`` with the example's alkalinity release, and
  writes the ``_uscl`` export.
- ``forge_parent_up`` is ``bgc_mode: cdr_lite`` in the ``upscaled`` CDR mode.

A CDR-LiTE run without MARBL reads the carbonate sensitivities from forcing files, since
computing them online needs MARBL, and no step of the workplan writes ``_cdrgas`` files. The
module writes one constant file per grid, which the ``child`` and ``parent_up`` steps read
through the ``carbonate-sensitivity-from`` directive (`write_carbonate_sensitivity`).

The example's ``cdr_metrics`` step is left out: it reads the ``_cdr`` output of MARBL's
``ALK_source``, which a CDR-LiTE run does not write (it writes ``_cdrtrc``).
"""

import copy
import typing as t
import warnings
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path

import f90nml
import numpy as np
import pytest
import yaml

from cstar.roms.file_system import GENERATED_NAMELIST_NAME
from cstar.roms.namelist import RomsNamelistV0_17_0, namelist_schema_for_ref
from cstar.roms.outputs import OUTPUT_ROOT_NAME, CarbonateSensitivityFile
from cstar.tests.integration_tests.cases import MODEL_SPEC, ROMS_REF
from cstar.tests.integration_tests.cli_harness import (
    DONE,
    kill_run,
    run_cstar,
    run_log_tails,
)
from cstar.tests.integration_tests.extended.test_nesting_upscaling_workplan import (
    CDF5_MAGIC,
    EXAMPLE_DIR,
    FORGE_STEPS,
    ROMS_FAILURE_PATTERN,
    ROMS_STEPS,
    USCL_BOUNDARIES,
    WORKPLAN,
    NestingRun,
    assert_injects_export,
    assert_injects_flux,
    child_start_days,
    open_dataset,
    schedule_and_wait,
    with_registry_sources,
)

if t.TYPE_CHECKING:
    from cstar.applications.forge.namelist_model import BgcMode

RUN_ID = "nesting-upscaling-cdr-lite-it"
STEPS = (
    *FORGE_STEPS,
    "parent",
    "nest_ic",
    "child",
    "upscale",
    "parent_up",
)
"""The example's steps without ``cdr_metrics``, in its order."""
ALL_DONE = dict.fromkeys(STEPS, DONE)
BGC_MODES: dict[str, "BgcMode"] = {
    "forge_parent": "none",
    "forge_child": "cdr_lite",
    "forge_parent_up": "cdr_lite",
}
"""The ``bgc_mode`` of each forge step's blueprint: physics only for the parent."""
SENSITIVITY_STEPS = ("child", "parent_up")
"""The ROMS steps that read carbonate sensitivities, which are the CDR-LiTE builds."""
ALK_TRACER = "CDR_OAE_ALK1"
DIC_TRACER = "CDR_OAE_DIC1"
CDR_TRACERS = (ALK_TRACER, DIC_TRACER)
"""The tracers of the child's one OAE release, in ROMS tracer order: the ``cdr_trc_name`` of
``upscaled_cdr.nc`` and the tracers ``parent_up`` receives."""
UPSCALED_TRACER_COUNTS = {"nt_cdr_oae": 1, "nt_cdr_dor": 0}
"""The CDR-LiTE tracer counts of ``parent_up``: ``upscaled`` mode generates no CDR forcing to
count them from, so they match `CDR_TRACERS` (one OAE pair, no DOR tracer)."""
ALK_SOURCE = f"{ALK_TRACER}_source"
"""The alkalinity ``parent_up`` injects, in meq/s per cell, which ``_cdrtrc`` holds with
``cdr_frc.cdr_source`` and ``cdr_lite_output.wrt_sources`` on."""
CDRTRC_GLOB = "*_cdrtrc.*.nc"
"""The ``_cdrtrc`` output files, which hold the CDR-LiTE tracers and their sources."""
DDIC_DCO2 = 16.0
"""The ``ddic_dco2`` of the carbonate sensitivity files, dDIC/dCO2 at every point and time."""
DDIC_DALK = 0.85
"""The ``ddic_dalk`` of the carbonate sensitivity files, dDIC/dALK at every point and time."""
SENSITIVITY_PERIOD = timedelta(hours=1)
"""The spacing of the records of the carbonate sensitivity files."""


def _uscl_export_without_marbl() -> bool:
    """Whether the namelist tier C-Star selects for ``ROMS_REF`` is ucla-roms 0.17.0 or later.

    A ``cdr_lite`` build without MARBL works from 0.10.0 (the ``upscaled`` CDR mode from
    0.11.0), but before 0.17.0 the child's ``_uscl`` export needs MARBL (``read_nml_upscale``).
    """
    with warnings.catch_warnings():  # a branch ref warns that it is not a release tag
        warnings.simplefilter("ignore")
        return issubclass(namelist_schema_for_ref(ROMS_REF), RomsNamelistV0_17_0)


pytestmark = [
    pytest.mark.requires_tools(
        "nccopy", "mpirun", "mpifort or gfortran", "GNU timeout or gtimeout"
    ),
    pytest.mark.skipif(
        not _uscl_export_without_marbl(),
        reason=(
            f"ucla-roms {ROMS_REF} is before 0.17.0: the child's _uscl export needs "
            "MARBL there (read_nml_upscale), and this test runs without MARBL"
        ),
    ),
]


def forge_blueprint(
    tutorial: dict[str, t.Any], bgc_mode: "BgcMode", data: dict[str, Path]
) -> dict[str, t.Any]:
    """Resolve the example's blueprint ``tutorial`` again as a build without MARBL.

    The domain, run window, partitioning, time step, topography, output settings and
    run-time overrides (the child's sponge on currents only) are the example's. The rest
    follows the ModelSpec (see the module docstring). The forcing is the example's physics
    only: ERA5 surface forcing, and GLORYS initial and boundary conditions where the
    example has them. The sources read the registry files (`with_registry_sources`).

    A ``cdr_lite`` build keeps the example's CDR forcing. A ``simple`` forcing becomes
    ``simple`` mode, which sets each release's ``tracer_set`` to the CDR-LiTE one, and an
    ``upscaled`` one stays ``upscaled``. The ``_cdrtrc`` stream takes the period and file
    length of the example's ``_cdr`` stream, which MARBL builds write and these do not.

    Returns
    -------
    dict
        The blueprint as written to YAML, which `ForgeBlueprint.from_yaml_data` reads.
    """
    from cstar.applications.forge.resolve import (
        build_forge_blueprint,
        extract_output_settings,
    )
    from cstar.catalog.domain_catalog import DomainCatalog

    run, domain, forcing = tutorial["run"], tutorial["domain"], tutorial["forcing"]
    inputs: dict[str, t.Any] = {
        "forcing": {
            "surface": [s for s in forcing["surface"] if s["type"] == "physics"],
            "tidal": [],
            "river": [],
        }
    }
    if forcing["initial_conditions"]:
        inputs["initial_conditions"] = {
            "source": forcing["initial_conditions"]["source"]
        }
    if forcing["boundary"]:
        inputs["forcing"]["boundary"] = {"source": forcing["boundary"]["source"]}

    outputs = extract_output_settings(tutorial["model_settings"])
    cdr_kwargs: dict[str, t.Any] = {}
    overrides = copy.deepcopy(tutorial["composition"]["overrides"])
    if (extract := tutorial["model_settings"]["extract_data"])["do_extract"]:
        # the length of the child boundary files, which the output settings do not hold
        overrides.setdefault("extract_data", {})["nrpf"] = extract["nrpf"]
    if bgc_mode == "cdr_lite":
        outputs["cdr_lite_output"] = {
            **outputs["cdr_lite_output"],
            "do_cdr_lite_output": True,
            **{k: outputs["cdr_output"][k] for k in ("output_period", "nrpf")},
        }
        outputs["cdr_output"] = {**outputs["cdr_output"], "do_cdr_output": False}
        if tutorial["cdr"]["mode"] == "upscaled":
            cdr_kwargs = {"cdr": {"mode": "upscaled"}}
            overrides.setdefault("param", {}).update(UPSCALED_TRACER_COUNTS)
        else:
            cdr_kwargs = {
                "cdr": {
                    "mode": "simple",
                    "cdr_forcing": tutorial["cdr"]["cdr_forcing"],
                }
            }

    blueprint = build_forge_blueprint(
        model_path=DomainCatalog().model_path(MODEL_SPEC),
        grid_name=domain["grid_name"],
        grid_kwargs=domain["grid_kwargs"],
        grid_kwargs_parent=domain["grid_kwargs_parent"],
        children=domain["children"],
        open_boundaries=domain["open_boundaries"],
        partitioning={k: v for k, v in domain["partitioning"].items() if v is not None},
        topography_source=domain["topography_source"],
        nest_period=domain["nest_period"],
        dt=domain["dt"],
        v_sponge=domain["v_sponge"],
        start_date=datetime.fromisoformat(run["start_date"]),
        end_date=datetime.fromisoformat(run["end_date"]),
        model_reference_date=datetime.fromisoformat(run["model_reference_date"]),
        name=tutorial["name"],
        forcing_inputs=inputs,
        output_settings=outputs,
        use_pio=tutorial["model_settings"]["cppdefs"]["use_pio"],
        bgc_mode=bgc_mode,
        roms_ref=ROMS_REF,
        run_time_overrides=overrides,
        **cdr_kwargs,
    )
    return with_registry_sources(yaml.safe_load(blueprint.to_yaml_str()), data)


def write_carbonate_sensitivity(directory: Path, blueprint: dict[str, t.Any]) -> Path:
    """Write the carbonate sensitivity file for the run of ``blueprint`` into ``directory``.

    The file stands in for the ``_cdrgas`` output of a MARBL run, which a CDR-LiTE run
    without MARBL cannot compute online. It holds ``ddic_dco2`` and ``ddic_dalk`` on the
    blueprint's rho grid (the ``nx`` x ``ny`` interior cells and one point beyond each
    side), constant in space and time, at records every `SENSITIVITY_PERIOD` from the
    blueprint's ``start_date`` to its ``end_date``, and the matching ``ddic_dco2_time`` and
    ``ddic_dalk_time`` in days since its ``model_reference_date``. It is a CDF-5 file, which
    ParallelIO needs to read it, and is named as ucla-roms names the stream.

    The values are arbitrary plausible constants. Only the file's layout matters here:
    CO2 exchange with the air is not under test.

    Returns
    -------
    Path
        ``directory``, which the ``carbonate-sensitivity-from`` directive reads.
    """
    import xarray as xr

    run = blueprint["run"]
    start = datetime.fromisoformat(run["start_date"])
    end = datetime.fromisoformat(run["end_date"])
    reference = datetime.fromisoformat(run["model_reference_date"])
    grid = blueprint["domain"]["grid_kwargs"]
    shape = (grid["ny"] + 2, grid["nx"] + 2)
    n_records = round((end - start) / SENSITIVITY_PERIOD) + 1
    days = np.array(
        [
            (start + i * SENSITIVITY_PERIOD - reference).total_seconds() / 86400
            for i in range(n_records)
        ]
    )
    time_attrs = {"long_name": f"relative time: days since {reference.isoformat(' ')}"}
    dims = ("time", "eta_rho", "xi_rho")
    ds = xr.Dataset(
        {
            "ddic_dco2": (dims, np.full((n_records, *shape), DDIC_DCO2, np.float32)),
            "ddic_dalk": (dims, np.full((n_records, *shape), DDIC_DALK, np.float32)),
            "ddic_dco2_time": ("time", days, time_attrs),
            "ddic_dalk_time": ("time", days, time_attrs),
        }
    )
    name = (
        f"{OUTPUT_ROOT_NAME}{CarbonateSensitivityFile.SUFFIX}"
        f".{start.strftime(CarbonateSensitivityFile.FMT_TS)}.nc"
    )
    directory.mkdir(parents=True, exist_ok=True)
    ds.to_netcdf(directory / name, format="NETCDF3_64BIT_DATA")
    return directory


def write_workplan(path: Path, data: dict[str, Path]) -> Path:
    """Write a copy of the example workplan for the CDR-LiTE run, with its inputs beside it.

    The copy has no ``cdr_metrics`` step. Each forge step reads a blueprint written next
    to ``path`` (`forge_blueprint`), and the ``child`` and ``parent_up`` steps read
    the carbonate sensitivity file written for their grid (`write_carbonate_sensitivity`)
    through the ``carbonate-sensitivity-from`` directive.

    Returns
    -------
    Path
        ``path``.
    """
    workplan = yaml.safe_load(WORKPLAN.read_text())
    workplan["description"] = (
        "Tiny 2-level nested UCLA-ROMS run with an ALK release in the child, upscaled "
        "to a rerun of the parent, with CDR-LiTE tracers and no MARBL"
    )
    workplan["steps"] = [s for s in workplan["steps"] if s["name"] in STEPS]
    blueprints: dict[str, dict[str, t.Any]] = {}
    for step in workplan["steps"]:
        if step["application"] != "forge":
            continue
        name = Path(step["blueprint"]).name
        blueprint = forge_blueprint(
            yaml.safe_load((EXAMPLE_DIR / name).read_text()),
            BGC_MODES[step["name"]],
            data,
        )
        blueprints[step["name"]] = blueprint
        target = path.parent / name
        target.write_text(yaml.safe_dump(blueprint, sort_keys=False))
        step["blueprint"] = str(target)
    for step in workplan["steps"]:
        if step["name"] in SENSITIVITY_STEPS:
            directory = write_carbonate_sensitivity(
                path.parent / "carbonate_sensitivity" / step["name"],
                blueprints[f"forge_{step['name']}"],
            )
            step.setdefault("directives", {})["carbonate-sensitivity-from"] = {
                "path": str(directory)
            }
    path.write_text(yaml.safe_dump(workplan, sort_keys=False))
    return path


@pytest.fixture(scope="module")
def run(
    integration_test_data: dict[str, Path],
    cstar_shim: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[NestingRun]:
    """Schedule the workplan once for the module and wait for all steps to finish.

    Prints the wall time from ``workplan submit`` to the last step's sentinel; ``-s``
    shows it.

    Yields
    ------
    NestingRun
        The finished run. Any step proxy still running at teardown is stopped.
    """
    root = tmp_path_factory.mktemp("nesting_upscaling_cdr_lite")
    state_home = root / "state"
    try:
        finished = schedule_and_wait(
            integration_test_data,
            cstar_shim,
            root,
            write=write_workplan,
            run_id=RUN_ID,
            steps=STEPS,
        )
    except BaseException:
        kill_run(state_home, RUN_ID, STEPS)
        raise
    print(
        f"\nnesting + upscaling workplan, CDR-LiTE: {finished.wall_seconds / 60:.1f} min "
        f"({finished.wall_seconds:.0f} s) with ucla-roms {ROMS_REF}"
    )
    yield finished
    kill_run(state_home, RUN_ID, STEPS)


def assert_alk_tracer_released(path: Path) -> None:
    """Assert the ``_cdrtrc`` file ``path`` has a finite ``CDR_OAE_ALK1`` with a positive maximum.

    The file is read raw, as ucla-roms writes ``_cdrtrc`` variables with no ``_FillValue``.
    The maximum must also be below netCDF's default fill value for the dtype, which
    unwritten points would hold and which would pass for a release.
    """
    from netCDF4 import default_fillvals

    with open_dataset(path) as ds:
        assert ALK_TRACER in ds, f"{path.name} has {sorted(ds.variables)}"
        values = ds[ALK_TRACER].values
    assert np.isfinite(values).all(), f"{path.name}: {ALK_TRACER} not finite"
    fill = default_fillvals[values.dtype.str[1:]]
    assert values.max() < fill, f"{path.name}: {ALK_TRACER} holds netCDF's default fill"
    assert values.max() > 0, f"{path.name}: {ALK_TRACER} is never positive"


def tracer_names(path: Path) -> list[str]:
    """The names in ``cdr_trc_name`` of the upscaled CDR forcing file ``path``, in column order."""
    with open_dataset(path) as ds:
        raw = ds["cdr_trc_name"].values
    return [(v.decode() if isinstance(v, bytes) else str(v)).strip() for v in raw]


def test_all_steps_done(run: NestingRun) -> None:
    """All eight sentinels reached ``Done``."""
    assert run.statuses == ALL_DONE, run_log_tails(run.data_home, RUN_ID)


def test_workplan_status_names_all_steps(run: NestingRun) -> None:
    """``cstar run status`` succeeds and shows every step as done."""
    # a wide terminal keeps rich from truncating step names
    proc = run_cstar({**run.env, "COLUMNS": "200"}, "run", "status", RUN_ID)
    assert proc.returncode == 0, proc.stderr
    for step in STEPS:
        assert step in proc.stdout
    assert proc.stdout.count("✔") == len(STEPS), proc.stdout


def test_child_export_has_cdr_lite_tracers_only(run: NestingRun) -> None:
    """The child's ``_uscl`` files hold CDR-LiTE fluxes and no MARBL ones.

    Each file has ``h_<side>`` and ``CDR_OAE_ALK1_add_<side>`` and
    ``CDR_OAE_DIC1_add_<side>`` for the sides the example's child blueprint opens. A run without MARBL has no
    ``ALK_add_<side>`` or ``DIC_add_<side>``, so the upscaler can only find the boundaries
    from ``h_<side>``.
    """
    child = yaml.safe_load((EXAMPLE_DIR / "forge_child.yaml").read_text())
    open_sides = [s for s, on in child["domain"]["open_boundaries"].items() if on]
    files = run.outputs("child", "*_uscl.*.nc")
    assert files, sorted(p.name for p in (run.root("child") / "output").iterdir())
    for path in files:
        with open_dataset(path) as ds:
            names = set(ds.variables)
        expected = {
            name
            for side in open_sides
            for name in (
                f"h_{side}",
                *(f"{tracer}_add_{side}" for tracer in CDR_TRACERS),
            )
        }
        assert expected <= names, f"{path.name} lacks {sorted(expected - names)}"
        marbl = {
            f"{tracer}_add_{side}"
            for side in USCL_BOUNDARIES
            for tracer in ("ALK", "DIC")
        } & names
        assert not marbl, f"{path.name} has MARBL fluxes {sorted(marbl)}"


def test_upscaled_forcing_is_cdf5(run: NestingRun) -> None:
    """``upscaled_cdr.nc`` is classic CDF-5 netCDF, which ParallelIO needs to read it."""
    (path,) = run.outputs("upscale", "upscaled_cdr.nc")
    assert path.read_bytes()[:4] == CDF5_MAGIC


def test_upscaled_forcing_names_the_cdr_lite_tracers(run: NestingRun) -> None:
    """``upscaled_cdr.nc`` names exactly the release's two tracers.

    ``cdr_trc_name`` is ``CDR_OAE_ALK1`` and ``CDR_OAE_DIC1``, and the tracer axis of
    ``cdr_trcflx_profile`` has that length.
    """
    (path,) = run.outputs("upscale", "upscaled_cdr.nc")
    names = tracer_names(path)
    with open_dataset(path) as ds:
        profile = ds["cdr_trcflx_profile"]
        n_columns = profile.sizes[profile.dims[2]]
    assert names == list(CDR_TRACERS), names
    assert n_columns == len(CDR_TRACERS), profile.sizes


def test_upscaled_forcing_time_and_flux(run: NestingRun) -> None:
    """``upscaled_cdr.nc`` has a time axis from the child's start and a non-zero ALK flux.

    ``cdr_time`` increases from the child's start. The ``CDR_OAE_ALK1`` column is finite
    with a non-zero maximum, and the closing record of the file is all zero.
    """
    (path,) = run.outputs("upscale", "upscaled_cdr.nc")
    column = tracer_names(path).index(ALK_TRACER)
    with open_dataset(path) as ds:
        cdr_time = ds["cdr_time"].values
        profile = ds["cdr_trcflx_profile"]
        everything = profile.values
        alk_flux = profile.isel({profile.dims[2]: column}).values
    assert np.all(np.diff(cdr_time) > 0), cdr_time
    # cdr_time holds the start of each hour the flux covers, so the first is the child's
    # start; a 1e-6 day tolerance is 0.09 s, where the default relative one is minutes
    assert cdr_time[0] == pytest.approx(child_start_days(), rel=0, abs=1e-6)
    assert np.isfinite(alk_flux).all()
    assert np.abs(alk_flux).max() > 0
    # the file ends with a closing record of zeros: cdr_time[-1] is the end of the last hour
    assert not everything[-1].any()


def test_parent_up_namelist_has_the_tracer_counts(run: NestingRun) -> None:
    """The namelist ROMS read for ``parent_up`` has one OAE tracer pair and no DOR tracer."""
    (namelist,) = run.root("parent_up").rglob(GENERATED_NAMELIST_NAME)
    param = f90nml.read(namelist)["param_settings"]
    found = {name: param[name] for name in UPSCALED_TRACER_COUNTS}
    assert found == UPSCALED_TRACER_COUNTS, found


def test_child_released_the_alk_tracer(run: NestingRun) -> None:
    """The child's ``_cdrtrc`` files show the release: ``CDR_OAE_ALK1`` is positive."""
    files = run.outputs("child", CDRTRC_GLOB)
    assert files, sorted(p.name for p in (run.root("child") / "output").iterdir())
    for path in files:
        assert_alk_tracer_released(path)


def test_export_reached_the_parent(run: NestingRun) -> None:
    """``parent_up``'s ``_cdrtrc`` files hold alkalinity: ``CDR_OAE_ALK1`` is positive.

    ``parent_up`` restarts from a parent run without CDR tracers, so the alkalinity it
    holds came through ``upscaled_cdr.nc``. The two conservation tests below say how much.
    """
    files = run.outputs("parent_up", CDRTRC_GLOB)
    assert files, sorted(p.name for p in (run.root("parent_up") / "output").iterdir())
    for path in files:
        assert_alk_tracer_released(path)


def test_parent_up_injects_the_upscaled_alk_flux(run: NestingRun) -> None:
    """``parent_up``'s ``CDR_OAE_ALK1_source``, summed over the domain, matches the file's ``CDR_OAE_ALK1`` flux.

    The column is the one ``cdr_trc_name`` names, not the first. Every record but the
    closing zero one is compared, as in the MARBL example's test of the same name, to
    ``CONSERVATION_RTOL``. That the file's records are the right hours of the child's
    export is checked by the next test.
    """
    (upscaled,) = run.outputs("upscale", "upscaled_cdr.nc")
    column = tracer_names(upscaled).index(ALK_TRACER)
    with open_dataset(upscaled) as ds:
        profile = ds["cdr_trcflx_profile"]
        flux = (
            profile.isel({profile.dims[2]: column})
            .sum(("s_rho", "ncdr_prof"), skipna=False)
            .values
        )
    assert_injects_flux(run, flux, ALK_SOURCE, CDRTRC_GLOB)


def test_parent_up_injects_the_childs_export_in_the_same_hour(run: NestingRun) -> None:
    """In each hour, ``parent_up`` injects the ``CDR_OAE_ALK1`` the child exported in that hour.

    This ties ``parent_up`` to the child's own ``CDR_OAE_ALK1_add_<side>`` in ``_uscl``,
    so a swapped column, a one-hour lag or a lost share of the flux fails it. It is the
    MARBL example's test of the same name, for the CDR-LiTE tracer.
    """
    assert_injects_export(run, ALK_TRACER, ALK_SOURCE, CDRTRC_GLOB)


@pytest.mark.parametrize("step", ROMS_STEPS)
def test_roms_logs_are_clean(run: NestingRun, step: str) -> None:
    """The ROMS step's stdout shows time stepping ran and contains no ROMS failure markers."""
    lines = run.log_text(step).splitlines()
    assert any("started time-stepping" in line for line in lines), "ROMS never stepped"
    hits = [line.strip() for line in lines if ROMS_FAILURE_PATTERN.search(line)]
    assert not hits, hits[:10]
