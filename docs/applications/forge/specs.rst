.. _forge-specs:

Specs
=====

A forge blueprint is composed from **specs**: named, reusable catalog
entries, each covering one aspect of a domain. Specs are intended to provide
modular, shareable building blocks for the different aspects of a complete
ocean model setup, so that you don't have to remake every individual choice
whenever you start a new model.

The wizard presents them as dropdowns, the resolver merges the chosen ones
(plus your edits) into a blueprint, and the blueprint records the resulting
values in full. Editing a spec afterwards does not change blueprints already
built from it.

Specs live in the :doc:`catalog <../../catalog_wizard/catalog>` as one file per entry,
``specs/<Kind>/<name>.yaml``. C-Star bundles a small set of each kind to start
from; save your own from the wizard's Review section or copy a bundled file
and edit it.

Types of specs
--------------

ModelSpec (``specs/ModelSpec/<name>.yaml``)
   A trusted model configuration: the pinned ROMS, MARBL and PIO code,
   the default biogeochemistry and PIO modes, and the
   model-level default settings. Choosing a model preset in the wizard
   selects one of these. Detailed below.

DomainSpec (``specs/DomainSpec/<name>.yaml``)
   A grid: its horizontal extent, resolution and rotation (``grid_kwargs``),
   number of vertical levels, which boundaries are open, the processor
   layout, and a default run window. The bundled ``wio-toy`` domain is:

   .. literalinclude:: ../../../cstar/catalog/bundled/specs/DomainSpec/wio-toy.yaml
      :language: yaml

ForcingSpec (``specs/ForcingSpec/<name>.yaml``)
   Which datasets supply the initial conditions and the surface, boundary,
   tidal and river forcing, including biogeochemical sources and the
   interpolation method for each. The bundled entries pair GLORYS and ERA5
   with different biogeochemical sources (unified climatology, GLODAP and
   WOA, or ESPER); ``glorys-era5-physics`` carries no biogeochemical source,
   for ``bgc_mode`` ``none`` and ``cdr_lite``. With MARBL on ucla-roms 0.14.0
   or later, the boundary forcing and the initial conditions need
   biogeochemical sources (a nested child gets its boundary from its parent).
   Under MARBL, one of those sources must supply chlorophyll (``CHL``) and one
   iron (``Fe``), from which ROMS-Tools derives the plankton and the iron
   ligand; the bundled ESPER and GLODAP/WOA entries take both from the unified
   climatology. See :doc:`source_datasets` for the sources.

OutputSpec (``specs/OutputSpec/<name>.yaml``)
   Which fields the model writes, how often, and how files are packed, per
   output stream, plus the restart frequency. The bundled
   ``daily-restarts``, ``weekly-restarts`` and ``monthly-restarts`` entries
   differ in restart cadence. In ``daily-restarts`` and ``weekly-restarts`` every
   stream divides the restart period, so restart boundaries never truncate a
   partially written file. ``monthly-restarts`` restarts at month starts, and
   its stream cadences are not tied to the restart period.

CdrSpec (``specs/CdrSpec/<name>.yaml``)
   Optional carbon dioxide removal forcing. Nothing is bundled; the wizard's
   Run setup section creates one from a netCDF file or by hand.

Model specs in detail
---------------------

A ModelSpec file has this shape:

.. code-block:: yaml

   schema_version: 2.1.0
   bgc_mode: marbl   # marbl, none or cdr_lite; the default for the wizard's biogeochemistry choice
   use_pio: false    # default for the wizard's ParallelIO checkbox

   code:
     roms:
       location: https://github.com/CWorthy-ocean/ucla-roms.git
       commit: 0.8.0            # or branch: main
     marbl:                     # optional; needed when bgc_mode can be marbl
       location: https://github.com/CWorthy-ocean/MARBL.git
       commit: marbl0.45.0-max-it-10
     pio:                       # optional; needed when use_pio can be true
       location: https://github.com/CWorthy-ocean/ParallelIO.git
       commit: 2.7.1-fork
     templates_commit: <C-Star commit>
     templates_compile_time:    # optional; used for ucla-roms before 0.17.0
       directory: cstar/additional_files/templates/forge/compile-time
       files: [cppdefs.opt.j2]
       file_hashes: {cppdefs.opt.j2: <sha256>}
     templates_run_time:
       directory: cstar/additional_files/templates/forge/run-time
       files: [marbl_in]
       file_hashes: {marbl_in: <sha256>}

   model_settings:
     cppdefs:
       sponge_tune: false
       nhy_forcing: true
       nox_forcing: true
     # one section per namelist group whose defaults are model-level

``bgc_mode`` and ``use_pio``
   Build modes rather than settings. They prepopulate the wizard, and Forge
   derives the matching compile-time switches from them and decides whether
   the MARBL and PIO code are pulled in, so PIO needs a ``code.pio`` pin.
   ``bgc_mode: cdr_lite`` builds ucla-roms' dedicated
   :ref:`CDR-LiTE <cdr-lite>` tracers without MARBL: it needs ucla-roms 0.10.0
   or later and a CDR forcing, and
   takes no biogeochemical forcing.

``archived``
   Optional, default ``false``. An archived spec stays fully usable: blueprints
   that name it load and run unchanged, and it appears in catalog listings.
   The only effect is that the wizard's model dropdown hides it unless
   "Show archived" is checked, so a catalog can retire a spec from day-to-day
   choice without breaking blueprints that compose it. A spec saved from the
   wizard is not archived, even when its base was.

``code``
   The repositories to build, each a ``location`` with a ``commit`` or
   ``branch``, and the render templates: the compile-time template that
   becomes ``cppdefs.opt`` and the run-time files copied alongside the
   namelist. ucla-roms 0.17.0 and later read no ``cppdefs.opt``: Forge writes
   the ``cppdefs`` settings into the namelist and leaves the compile-time
   template out of the blueprint. A spec pinned to such a release may omit
   ``templates_compile_time``, but keeping it lets you set an older ucla-roms
   version on that model; a spec pinned to an earlier release needs it.
   roms-marbl-gpu 0.2.0 and later read no ``cppdefs.opt`` either, so the GPU
   specs (``roms-marbl-gpu-0.3.1-default``, the default, and
   ``roms-marbl-gpu-0.2.0-default``) have no ``templates_compile_time``.
   Templates are pinned to a commit and, per file,
   to a checksum of its content, so a model spec always renders with the
   templates it was validated against even as C-Star's bundled copy moves on.
   Details are in
   :doc:`../../developers/forge_templates`.

   A ``marbl_in`` you supply yourself must be in MKS units (lengths in m),
   like Forge's: generate it with MARBL's
   ``MARBL_generate_settings_file.py -u mks``. The generator's default is
   cgs, which ROMS would use unconverted, and ucla-roms 0.18.0 and later
   stop at start-up on a cgs file.

   The ucla-roms pin decides which namelist Forge writes. A release tag
   (``commit: 0.13.0``) selects that release's namelist exactly; a commit hash
   selects the release it descends from; a branch gets the newest namelist
   C-Star has, with a warning. A release newer than the newest one your C-Star
   knows (``cstar --version`` prints it) also gets the newest namelist C-Star
   has, with a warning naming both releases: if that release changed the
   namelist, ROMS may stop on the generated file or run on the default of a
   key it lacks. Upgrade C-Star before adopting a newer ucla-roms release.

``model_settings``
   The model-level defaults, one top-level key per namelist section or
   scalar (``cppdefs``, ``param``, ``tides``, ``marbl_bgc``, ...). This is the
   same structure as ``model_settings`` in the blueprint. Every compile-time
   template listed must have a matching section here; a ``cppdefs.opt.j2``
   template requires a ``cppdefs`` section, and a model spec that lacks it
   fails to load. Values that depend on the domain or forcing (open-boundary
   switches, the MARBL and tides switches, the processor grid) are set by the
   resolver and are left out of the spec; only genuinely model-level
   defaults belong here. Keys are Forge's lowercase setting names (``llm``,
   ``np_xi``, ``wrt_z``), not the ROMS namelist spelling (``LLm``,
   ``NP_XI``, ``wrt_Z``).

Settings that a newer ROMS knows and an older one does not are declared only
by the specs for that ROMS version; the template renders them off when a
spec omits them, so older specs are unaffected by additions.

The bundled model specs
~~~~~~~~~~~~~~~~~~~~~~~

``roms-marbl-0.18-default`` (ucla-roms 0.18.0) is the wizard's default. It adds the
tracer advection schemes (``tracer_advection``), the vertical smoothing of LMD
mixing (``vertical_mixing.lmd_vsmooth``, which it turns off) and the MARBL tendency
filter (``marbl_bgc.marbl_tendency_limit``), and ROMS 0.18.0 reads the bulk-forcing air
temperature and humidity at 2 m, the height roms-tools writes. ``roms-marbl-0.17-default``
(ucla-roms 0.17.1) stays to reproduce 0.17.1 answers. ucla-roms
0.17.0 has no ``cppdefs.opt``: Forge writes the ``cppdefs`` settings of a spec into
the namelist, so the spec keeps the same ``model_settings`` as 0.16 and the output
files record the settings in a global attribute. Older ``roms-marbl-0.N-default``
entries pin earlier releases (``roms-marbl-0.16-default`` stays for ucla-roms
0.16.0, to reproduce 0.16.0 answers: 0.17.0 writes monthly restarts at the month
start, puts the passive and CDR-LITE tracers in the history file and computes the
``calc_pflx`` pressure fluxes without ``DIAGNOSTICS``; it is also the release to pin
for a ``cppdefs.opt`` that ROMS reads;
``roms-marbl-0.15-default``
stays for ucla-roms 0.15.0, to reproduce 0.15.0 answers: 0.16.0 changes the 3-D
results, the averages files and the vertical velocity output;
``roms-marbl-0.14-default``
stays for ucla-roms 0.14.0, whose extracted child-boundary data hold u, v and
tracers one parent time step older than 0.15.0's;
``roms-marbl-0.13-default``
stays for ucla-roms 0.13.1, which reproduces earlier results where water flows in
through an open boundary (0.14.0 changed the tracer inflow there);
``roms-marbl-0.12-default``
stays for ucla-roms 0.12.0, which predates the sponge's tracer diffusivity
``v_sponge.v_sponge_trc`` and whose averaged MARBL output differs after a restart;
``roms-marbl-0.11-default`` stays for ucla-roms 0.11.0, which predates the
``cdr_lite.cdr_carbonate_sensitivity_time_interpolation`` switch;
``roms-marbl-0.10-default`` stays for ucla-roms 0.10.1, which predates the
constant-iron option;
``roms-marbl-0.9-default`` stays for ucla-roms 0.9.1, which predates the
``cdr_lite`` mode's minimum). The bundled domains and the example blueprint use
``roms-marbl-0.18-default``. To build ucla-roms ``main``, keep that Model
preset and set its ucla-roms version to ``main``. For an earlier release, use that
release's preset: ``roms-marbl-0.18-default`` turns off ``vertical_mixing.lmd_vsmooth``,
which releases before 0.18.0 cannot do, so Forge refuses it there.

``roms-marbl-0.3-default`` through ``roms-marbl-0.11-default`` and
``cson_roms-marbl_v0.1`` are marked ``archived: true``. They remain
loadable, and blueprints that name them keep working, but the wizard's model
dropdown lists them only when "Show archived" is checked (loading a blueprint
that uses one checks the box for you). ``archived`` works the same way in a
spec of your own catalog.

.. literalinclude:: ../../../cstar/catalog/bundled/specs/ModelSpec/roms-marbl-0.18-default.yaml
   :language: yaml
   :lines: 1-36

Tracer advection and other 0.18 settings
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A model pinned to ucla-roms 0.18.0 or later, such as ``roms-marbl-0.18-default``,
or to roms-marbl-gpu 0.3.1 or later, such as ``roms-marbl-gpu-0.3.1-default``,
has three more settings, in the blueprint's ``model_settings`` or in the wizard's
"Physics & subgrid tuning" pane (``marbl_tendency_limit`` is in its
"Biogeochemistry (BGC / MARBL)" pane):

.. code-block:: yaml

   model_settings:
     tracer_advection:
       active_horizontal: u3        # temperature and salinity: u3 or hsimt
       active_vertical: default     # default, u3, c4 or spline (with u3 horizontal only)
       passive_horizontal: u3       # every other tracer: u3, hsimt or mpdata
       passive_vertical: default
       passive_posdef_limit: false  # keep the passive tracers non-negative
     vertical_mixing:
       lmd_vsmooth: false           # vertical smoothing of the LMD mixing coefficients
     marbl_bgc:
       marbl_tendency_limit: none   # none or cell: scale MARBL's tendencies to stay non-negative

The values shown are the spec's. Apart from ``lmd_vsmooth`` they are ucla-roms's
defaults, which advect as earlier releases do. ucla-roms smooths the mixing
coefficients by default, as earlier releases always did; the bundled specs turn
the smoothing off, because in ucla-roms's North Pacific and California Current
tests (ucla-roms #571) it eroded the halocline and deepened the winter mixed layer.
``hsimt`` and ``mpdata`` advect vertically as well, so they take ``default`` as
the vertical scheme. To advect with parabolic splines, choose ``spline`` as a
block's vertical scheme: from 0.18.0 Forge refuses ``cppdefs.parabolic_splines``
on, and the wizard shows that switch only for earlier releases, or while a loaded
blueprint has it on, so it can be turned off. (A ucla_roms
blueprint can still set ``numerics_settings.parabolic_splines`` in its
``namelist_overrides``; ROMS then also gives ``hsimt`` and ``mpdata`` blocks a
spline predictor.) Forge refuses, before generating any input, a combination
ROMS stops on: ``mpdata`` or the limiter with CDR-LiTE tracers, and ``hsimt``,
``mpdata`` or the limiter with ``diagnostics.diag_trc`` or upscaling.
``hsimt``, ``mpdata`` and the limiter add work per step; ``mpdata`` is the
most expensive. The GPU model has no parabolic splines, so Forge refuses ``spline``
for it. A model pinned to an earlier release refuses any of these
settings off its default.

To load a ModelSpec file into a validated object from Python, see
:doc:`../../reference/python`.
