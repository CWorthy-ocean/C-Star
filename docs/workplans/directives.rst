Directives
==========

A directive is a per-step instruction, given under a step's ``directives:``
mapping, that runs on the compute node just before the application starts and
modifies the blueprint using information that only exists at run time -- for
example, a restart file written by an earlier step.

Existing directives
-------------------

continue-from
`````````````

Sets a step's initial conditions from a restart file of an earlier run.
Configure exactly one restart source:

- ``step`` -- the name of an earlier step whose output holds the restart file;
  a step of another workplan run is named ``<step>@<alias>`` (see
  :ref:`workplan_external_runs`)
- ``path`` -- a fixed directory or file path to the restart file

``step`` and ``path`` are mutually exclusive. The step named by ``step`` must
be listed in the step's ``depends_on``, directly or through an earlier step.

By default the latest restart file in the source is used. To continue from a
different one, add:

- ``timestamp`` -- the date and time of the restart to use: an ISO 8601
  date-time (``2012-02-01 00:00:00`` or ``2012-02-01T00:00:00``), a date alone
  (``2012-02-01``, meaning midnight), or the 14-digit stamp from the restart
  file's name (``20120201000000``)

Only the restart whose file name carries exactly that timestamp is used. The
timestamp is matched against the file name -- the date C-Star uses as the
step's start date -- not against the time records inside the file.

.. code-block:: yaml

    directives:
      continue-from:
        step: parent_run
        timestamp: 2012-02-01 00:00:00

If the step also carries an explicit ``runtime_params.start_date`` override
(via ``blueprint_overrides``) that disagrees with the restart file this
directive locates, a warning is logged. It's recommended not to override
the start date directly when using ``continue-from`` -- let the directive
set the correct date for you.

nest-from
`````````

Supplies boundary forcing for a nested child run from a parent (or sibling)
simulation. Configure exactly one of:

- ``step`` -- the name of the step whose output holds the parent run's
  boundary files; a step of another workplan run is named ``<step>@<alias>``
  (see :ref:`workplan_external_runs`) and must be listed in ``depends_on``
- ``path`` -- a fixed directory or file path to the parent run's boundary
  files

Several sources can be joined by separating them with ``;`` in a single
``step`` or ``path`` value; boundary files from every listed source are
combined, in the order given. If your parent and child are split into matching
time segments, you may need to specify the directly corresponding parent segment
as well as the one right after it, so that ROMS has enough forcing data to finish
the last time step. Before ROMS starts, the step stops with an error naming the
files if their records leave a gap or do not cover its ``start_date`` to
``end_date``; list every parent segment, e.g. ``step: parent_1;parent_2;parent_3``.

A parent with several child grids writes boundary files for each one, named
``<child name>_bry.<timestamp>.nc``. Use ``child_name`` to pick the child that
this step is nested in:

.. code-block:: yaml

   steps:
     - name: salish_sea
       directives:
         nest-from:
           step: parent
           child_name: salish-sea

You can leave ``child_name`` out when the parent wrote boundary data for one
child.



carbonate-sensitivity-from
``````````````````````````

Supplies the carbonate sensitivities that a CDR-LiTE run reads as surface
forcing -- the variables ``ddic_dco2`` and ``ddic_dalk`` -- from an earlier
UCLA-ROMS run, by setting the blueprint's ``forcing.carbonate_sensitivity``
dataset. Configure exactly one of:

- ``step`` -- the name of the step whose output holds the carbonate
  sensitivity files; a step of another workplan run is named
  ``<step>@<alias>`` (see :ref:`workplan_external_runs`). The step must be
  listed in the step's ``depends_on``, directly or through an earlier step.
- ``path`` -- a fixed directory or file path to the carbonate sensitivity files

``step`` and ``path`` are mutually exclusive. Several sources can be joined by
separating them with ``;`` in a single ``step`` or ``path`` value; the files
from every listed source are combined, in the order given, and every listed
source must contain carbonate sensitivity files. As with ``nest-from``, the
files must cover the step's ``start_date`` to ``end_date`` without a gap.

ROMS writes the sensitivities to ``<output_root_name>_cdrgas.<timestamp>.nc``
files only when the producing run has MARBL enabled and its namelist sets
``do_cdr_gas_exch_output`` to true (``cdr_gas_exch_output_settings`` in the
blueprint's ``namelist_overrides``; ``cdr_gas_exch_output`` in a forge output
spec), so the step the directive reads from must be a UCLA-ROMS run with MARBL and
that option on. The files found there replace any ``forcing.carbonate_sensitivity``
entries already in the blueprint.

.. code-block:: yaml

    directives:
      carbonate-sensitivity-from:
        step: marbl_run

.. note::

    ucla-roms releases up to 0.9.1 write the ``_cdrgas`` files without the
    forcing time variables a CDR-LiTE build expects. A CDR-LiTE step fed from
    such a run fails during setup with a message naming the missing
    variables.

offline-physics-from
````````````````````

Supplies the saved physics that an offline run (the ucla-roms offline branch)
reads, from the history or average output of an earlier UCLA-ROMS run on the same
grid, by setting the blueprint's ``forcing.offline_physics`` dataset. Configure
exactly one of ``step`` or ``path``, as for ``carbonate-sensitivity-from``
(several sources joined by ``;``), and optionally:

- ``kind`` -- ``history`` (the default, ``output_his`` files) or ``average``
  (``output_avg`` files)
- ``swflx`` -- ``history`` (``output_flx_his`` files) or ``average``
  (``output_flx_avg`` files, written when the online run sets ``sflx_avg``):
  the online run's surface-flux stream, which holds the saved rain minus
  evaporation ``swflx`` (in ``m/s``). It is listed in ``forcing.offline_physics``
  after the physics. Give it exactly when the blueprint's ``namelist_overrides``
  set ``offline_settings.offline_read_swflx`` to true, and set that when you give
  it; the step stops otherwise. The producing run must set
  ``surf_flx_output_settings.wrt_swflx`` (with ``output_period_sflx`` at the
  physics cadence) for these files to exist. The online run writes its first ``swflx`` record
  one output period after its start, so start the offline run at or after it.

Before ROMS starts, the step stops with an error naming the files if they lack a
record at or before its ``start_date`` or one strictly after its ``end_date``
(the last step reads the record after it), or leave a gap. The records are read
on ``offline_settings.offline_time_name`` (``ocean_time`` by default), in seconds,
hours or days by the variable's ``units`` (ROMS writes ``second``; it
reads only these lower-case words). The files found replace any
``forcing.offline_physics`` entries already in the blueprint.

The directive and the per-run choice of files read ``offline_time_name`` from
the blueprint's ``namelist_overrides``. If you set it only in the namelist file,
physics files without ``ocean_time`` are staged whole and the directive refuses
them: set it in ``namelist_overrides``.

Joined physics files are partitioned at each launch, which takes time in
proportion to their size; with ``use_pio`` ROMS reads the joined files and
nothing is partitioned.

.. code-block:: yaml

    directives:
      offline-physics-from:
        step: online_run
        kind: average
        swflx: average

flux-correction-from
````````````````````

Supplies the barotropic flux correction that an offline run with
``offline_settings.offline_flux_cor`` reads, from the file a ``flux_correction``
step wrote (see :doc:`../applications/transformations/flux_correction`). It sets
the blueprint's ``forcing.offline_flux_correction`` and
``offline_settings.offline_flux_cor``, and nothing else. Configure exactly one of:

- ``step`` -- a ``flux_correction`` step, whose ``output/flux_correction.nc`` is used
- ``path`` -- the file, or the directory that holds ``flux_correction.nc``

ROMS reads one correction file, so neither takes several sources joined by ``;``.
The step that uses it must list the ``flux_correction`` step in ``depends_on``.

.. code-block:: yaml

    directives:
      flux-correction-from:
        step: flux

offline-settings-from
`````````````````````

Goes on a ``flux_correction`` step and names the offline run it makes the
correction for. It sets the step's ``offline_blueprint`` to that run's blueprint as
it will start, so the time step, saved physics, open sides, surface flux, river
file and run window are written once, on the offline step. The only
configuration is ``step``, the ``ucla_roms`` step whose ``flux-correction-from``
names this step; this step's ``depends_on`` must list the steps that offline
step reads from, and scheduling refuses the workplan if it does not.

.. code-block:: yaml

    directives:
      offline-settings-from:
        step: offline

Ordering
--------

A step's ``blueprint_overrides`` are applied first, then its directives, in
the order they are listed under ``directives:``.

Example
-------

The following workplan runs a parent simulation, then a child step nested
inside it. The child step continues from the parent's restart file and takes
its boundary forcing from the parent's output.

.. code-block:: yaml

    name: nesting_example
    description: Run a parent simulation, then a nested child run
    state: draft

    steps:
      - name: parent_run
        application: ucla_roms
        blueprint: ./blueprints/parent_blueprint.yaml

      - name: child_run
        application: ucla_roms
        blueprint: ./blueprints/child_blueprint.yaml
        depends_on:
          - parent_run
        directives:
          continue-from:
            step: parent_run
          nest-from:
            step: parent_run

Running a single blueprint with directives
--------------------------------------------

Outside a workplan, ``cstar blueprint run --directives <file>`` applies a
directive file to a single blueprint before running it. The file has the
same ``directives:`` mapping used in a step:

.. code-block:: yaml

    directives:
      continue-from:
        path: /path/to/parent_run/output
      nest-from:
        path: /path/to/parent_run/output
