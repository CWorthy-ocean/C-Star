.. _blueprints-carbonate-process-model:

carbonate-process-model (experimental)
======================================

The ``carbonate_process_model`` application runs
`carbonate-process-model <https://github.com/CWorthy-ocean/carbonate-process-model>`_,
a model of the seawater carbonate chemistry that follows an ocean alkalinity
enhancement dose: how the dosed mineral dissolves, how its particles sink, and how
much CO2 the water takes up from the air. It runs either a single well-mixed
**box** or a **water column** of layers, and writes the results as NetCDF.

.. warning::

   The application is experimental. Its blueprint and behavior may change in any
   C-Star release without a deprecation period, and every check and run says so.

The blueprint is the model's own format, so the same file also runs with the
model's command line, ``python -m carbonate_process_model.blueprint``. C-Star
fetches the pinned model commit, checks the blueprint with the model before
anything is queued, and records the run.

Running a box
-------------

This blueprint doses a 10 m box with a brucite slurry and follows it for five
days. It is the model's ``examples/blueprint/brucite_slurry_box.yaml``, with its
``output`` section left out and ``baseline: true`` added:

.. code-block:: yaml

   application: carbonate_process_model
   name: brucite-slurry-box
   description: One brucite slurry dose in a 10 m well-mixed box.

   code:
     location: https://github.com/CWorthy-ocean/carbonate-process-model.git
     commit: 867ba53dfee558027b35f1e29292172b66bc1e0c

   engine:
     name: kei_co2_python

   box:
     cell_depth: 10.0      # m
     dt: 900.0             # s
     dilution: 0.0         # per day

   run:
     days: 5
     dic0: 2100.0          # mmol/m^3
     alk: 2400.0           # mmol/m^3
     temp: 15.0            # degC
     sal: 35.0
     wind: 7.0             # m/s
     atm_co2: 420.0        # ppm
     piston_model: wanninkhof2014

   doses:
     slurry:
       start_hour: 0
       reagent: Mg(OH)2
       moles_per_kg: 0.0002
       particles: {median_radius: 3.0, gsd: 1.6}

   particles:
     r_min: 0.5            # um
     r_max: 100.0
     n_bins: 12
     populations:
       brucite:
         mineral: Brucite
         allow_growth: false
         overrides: {roughness: 1000.0}

   baseline: true

Check it, then run it:

.. code-block:: console

   $ cstar blueprint check brucite_slurry_box.yaml
   Warning: The carbonate_process_model application is experimental and may change or be removed without notice.
   The blueprint `brucite-slurry-box` is valid

   $ cstar blueprint run brucite_slurry_box.yaml
   ...
   2026-12-17 09:34:19,519 [INFO] - app.py:175 - Running carbonate-process-model 867ba53dfee558027b35f1e29292172b66bc1e0c
   ...
   Blueprint execution completed

The first check of a commit fetches that commit of the model into C-Star's cache,
and later checks and runs reuse it. Fetching needs git 2.25 or later; if the
system's git is older, install one into the environment with
``conda install -c conda-forge git``. The run writes its results into the step's directory,
``$CSTAR_DATA_HOME/blueprint_runs/carbonate_process_model/brucite-slurry-box``
unless the blueprint sets ``working_dir``:

.. code-block:: text

   output/brucite-slurry-box.nc            the results, along time, with units
   output/brucite-slurry-box.baseline.nc   the same run with the doses removed
   work/model_blueprint.yaml               the blueprint as the model read it
   cstar-step.yaml                         the files written, the model commit and
                                           the digests of the input files

What it contains
----------------

Besides the core fields every blueprint has (``name``, ``description``,
``application: carbonate_process_model`` and an optional ``working_dir``), the
blueprint holds:

``code``
   The model repository and the full 40-character hash of the commit to run.
   The model has no release tags, so a commit hash is how a blueprint says which
   version of the model it was written for, and older blueprints keep running at
   their own commit.
``engine``, ``box`` or ``column``, ``water_column``, ``forcing``, ``doses``, ``particles``, ``minerals``, ``run``
   The model's sections. Each passes the model's own argument names and units to
   one part of the model; the model's README and its example blueprints describe
   them. A blueprint has either ``box`` or ``column``, which picks the model.
   The ``kei_co2_python`` and ``pyco2sys`` engines run in a standard C-Star
   environment; ``phreeqc`` and ``pytzer`` need their Python packages installed,
   and ``kei_co2_fortran`` and ``marchemspec`` are not supported.
   C-Star does not list what a section holds: ``cstar blueprint check`` asks the
   model at the pinned commit to check every section, so a misspelled argument, a
   dose off the time step or a missing engine package is reported before a run
   starts.
``baseline``
   ``true`` also runs the blueprint with its ``doses`` removed, so every result
   comes with the no-dose run it is compared against. It doubles the run time.

Paths to input files, such as the ``location`` of ``forcing`` or
``water_column``, are relative to the blueprint file. The model's ``output``
section is ignored with a warning, as C-Star writes to the step's ``output``
directory. The published JSON schema is listed under :doc:`../schemas/index`.

Where to run it
---------------

A box run, or a column of a few days, takes seconds to a minute: run it with
``cstar blueprint run`` on a laptop or a workstation. The model's guide puts a
water column at half an hour to three hours per simulated year, so send a column
of weeks or more to
the scheduler with ``cstar blueprint submit``, or make it a step of a
:doc:`workplan <../workplans/index>` with a walltime in the step's
``compute_overrides`` (see :ref:`workplan_compute_environment`). The model runs
as one process on one node.
