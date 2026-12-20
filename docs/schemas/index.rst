Schema Reference
################

Workplans
---------

Schemas for the built-in `Workplan` are listed here.

- :download:`Workplan Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/wp/workplan_schema.1.0.0.json>`
- :download:`Workplan Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/wp/workplan_schema.1.1.0.json>`:
  adds the run a ``runs`` alias resolved to when the workplan was scheduled (``id``, ``path``).
- :download:`Workplan Schema v1.2.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/wp/workplan_schema.1.2.0.json>`:
  adds the version of the schema the workplan was written with (``schema_version``); a workplan without one reads as 1.0.0.

Runs
----

Schemas for the files a run leaves behind are listed here. See
:ref:`workplan_run_manifest`.

- :download:`Run Manifest Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.0.0.json>`:
  ``cstar-run.yaml``, the description of a run: its attempts, its steps and what it depends on.
- :download:`Step Record Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/step_record_schema.1.0.0.json>`:
  ``cstar-step.yaml``, what one step did, written by the step itself.
- :download:`Run Manifest Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.1.0.json>`:
  adds the inputs each attempt carried (``directory``, ``carried``) and each step's carried blueprint (``carried_blueprint``).
- :download:`Step Record Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/step_record_schema.1.1.0.json>`:
  adds the blueprint file the step ran (``blueprint_file``).
- :download:`Run Manifest Schema v1.2.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.2.0.json>`:
  adds each step's latest submission (``launcher``, ``job_id``, ``submitted_at``).
- :download:`Step Record Schema v1.2.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/step_record_schema.1.2.0.json>`:
  adds what ran the step (``execution``).
- :download:`Run Manifest Schema v1.3.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.3.0.json>`:
  adds the uuid of each external run (``id``).
- :download:`Run Manifest Schema v1.4.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.4.0.json>`:
  adds the content digest of each product (``digest``).
- :download:`Step Record Schema v1.3.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/step_record_schema.1.3.0.json>`:
  adds the content digest of each product (``digest``).
- :download:`Run Manifest Schema v1.5.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.5.0.json>`:
  adds the schema version of the blueprint each step's definition was hashed from (``blueprint_schema_version``), and tags each step's ``definition_hash`` with the recipe that computed it (``def-v2:<hex>``: current application names, fields at their defaults left out). A hash with another tag or none, such as every hash an older manifest recorded, is not compared when its run is re-entered, nor is one whose blueprint has since moved to another schema major.
- :download:`Run Manifest Schema v1.6.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/run_manifest_schema.1.6.0.json>`:
  adds the digest of the system file each attempt used (``system_spec_digest``).
- :download:`Step Progress Marker Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/run/step_progress_schema.1.0.0.json>`:
  ``cstar-step-progress.yaml``, written by the step process when it starts and again once its working directory is ready to resume from (``phase``).

Systems
-------

The schema of the files that describe each machine C-Star knows: its modules,
environment variables, scheduler and queues, and how C-Star recognises it. The
files C-Star ships are in ``cstar/catalog/bundled/systems/``.

- :download:`System Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/system/system_schema.1.0.0.json>`

Blueprints
----------

Schemas for the built-in blueprints are listed here. Each blueprint's
``schema_version`` is semver read from an older file's point of view: a newer
major means older files need migration (automatic where the application provides
an adapter), while an older minor or patch loads unchanged, and so does a newer
minor or patch that sets no field the installed C-Star does not know. See
:ref:`versioning_blueprint_schema`.

UCLA-ROMS Blueprint
~~~~~~~~~~~~~~~~~~~

The `ucla_roms` blueprint enables the orchestration of an application that
executes a UCLA-ROMS simulation.

- :download:`UCLA-ROMS Blueprint Schema v3.3.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms/ucla_roms_schema.3.3.0.json>`
- :download:`UCLA-ROMS Blueprint Schema v3.3.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms/ucla_roms_schema.3.3.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.
- :download:`UCLA-ROMS Blueprint Schema v3.4.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms/ucla_roms_schema.3.4.0.json>`:
  ``code.compile_time`` is optional for ucla-roms 0.17.0 and later.
- :download:`UCLA-ROMS Blueprint Schema v4.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms/ucla_roms_schema.4.0.0.json>`:
  ``nesting_info`` maps each child grid's name to its nesting dataset.
- :download:`UCLA-ROMS Blueprint Schema v4.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms/ucla_roms_schema.4.1.0.json>`:
  ``forcing.offline_physics`` lists the saved physics an offline run reads, and
  ``forcing.offline_flux_correction`` its flux-correction file.

UCLA-ROMS GPU Blueprint
~~~~~~~~~~~~~~~~~~~~~~~

The `ucla_roms_gpu` blueprint enables the orchestration of an application that
executes a UCLA-ROMS simulation on GPUs (roms-marbl-gpu).

- :download:`UCLA-ROMS GPU Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms_gpu/ucla_roms_gpu_schema.1.0.0.json>`
- :download:`UCLA-ROMS GPU Blueprint Schema v1.0.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms_gpu/ucla_roms_gpu_schema.1.0.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.
- :download:`UCLA-ROMS GPU Blueprint Schema v1.0.2 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms_gpu/ucla_roms_gpu_schema.1.0.2.json>`:
  the ``code.run_time`` description names the namelist each roms-marbl-gpu release
  reads (the ucla-roms 0.17.0 namelist from 0.2.0).
- :download:`UCLA-ROMS GPU Blueprint Schema v2.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms_gpu/ucla_roms_gpu_schema.2.0.0.json>`:
  ``nesting_info`` maps the child grid's name to its nesting dataset; the GPU
  model reads one child.
- :download:`UCLA-ROMS GPU Blueprint Schema v2.0.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms_gpu/ucla_roms_gpu_schema.2.0.1.json>`:
  the ``code.run_time`` description names the namelist each roms-marbl-gpu release
  reads (the ucla-roms 0.17.0 namelist for 0.2.0 and 0.3.0, the 0.18.0 one from
  0.3.1).
- :download:`UCLA-ROMS GPU Blueprint Schema v2.0.2 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/ucla_roms_gpu/ucla_roms_gpu_schema.2.0.2.json>`:
  lists ``forcing.offline_physics`` and ``forcing.offline_flux_correction``, which the GPU model does not read and refuses.

ROMS-MARBL Blueprint (earlier name)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

These schemas were published under the application's earlier name, `roms_marbl`.

- :download:`ROMS-MARBL Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/roms_marbl/roms_marbl_schema.1.0.0.json>`
- :download:`ROMS-MARBL Blueprint Schema v2.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/roms_marbl/roms_marbl_schema.2.0.0.json>`
- :download:`ROMS-MARBL Blueprint Schema v2.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/roms_marbl/roms_marbl_schema.2.1.0.json>`
- :download:`ROMS-MARBL Blueprint Schema v3.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/roms_marbl/roms_marbl_schema.3.0.0.json>`
- :download:`ROMS-MARBL Blueprint Schema v3.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/roms_marbl/roms_marbl_schema.3.1.0.json>`
- :download:`ROMS-MARBL Blueprint Schema v3.2.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/roms_marbl/roms_marbl_schema.3.2.0.json>`


Hello World Blueprint
~~~~~~~~~~~~~~~~~~~~~

The `hello_world` blueprint is an example starting point for creating and
running custom applications with user-provided blueprints.

- :download:`Hello World Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/hello_world/hello_world_schema.1.0.0.json>`
- :download:`Hello World Blueprint Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/hello_world/hello_world_schema.1.1.0.json>`
- :download:`Hello World Blueprint Schema v1.1.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/hello_world/hello_world_schema.1.1.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.


Plotter Blueprint
~~~~~~~~~~~~~~~~~

The `plotter` blueprint is a more complex example of creating and
running a custom application with user-provided blueprints.


- :download:`Plotter Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/plotter/plotter_schema.1.0.0.json>`
- :download:`Plotter Blueprint Schema v2.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/plotter/plotter_schema.2.0.0.json>`
- :download:`Plotter Blueprint Schema v2.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/plotter/plotter_schema.2.1.0.json>`
- :download:`Plotter Blueprint Schema v2.1.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/plotter/plotter_schema.2.1.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.


CDR Metrics Blueprint
~~~~~~~~~~~~~~~~~~~~~

The `cdr_metrics` blueprint computes CDR metrics from the `_cdr` output of
UCLA-ROMS runs with MARBL.

- :download:`CDR Metrics Blueprint Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/cdr_metrics/cdr_metrics_schema.1.1.0.json>`
- :download:`CDR Metrics Blueprint Schema v1.1.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/cdr_metrics/cdr_metrics_schema.1.1.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.


carbonate-process-model Blueprint (experimental)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The `carbonate_process_model` blueprint runs carbonate-process-model's box or
water column. It is experimental: its fields may change in any release, and an
older version is not migrated.

- :download:`carbonate-process-model Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/carbonate_process_model/carbonate_process_model_schema.1.0.0.json>`


Nesting Initial Conditions Blueprint
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The `nest_ic` blueprint builds a child grid's initial conditions from a parent
run's restart file.

- :download:`Nest IC Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/nest_ic/nest_ic_schema.1.0.0.json>`
- :download:`Nest IC Blueprint Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/nest_ic/nest_ic_schema.1.1.0.json>`
- :download:`Nest IC Blueprint Schema v1.2.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/nest_ic/nest_ic_schema.1.2.0.json>`
- :download:`Nest IC Blueprint Schema v1.2.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/nest_ic/nest_ic_schema.1.2.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.


Upscaler Blueprint
~~~~~~~~~~~~~~~~~~

The `upscaler` blueprint upscales a nested child grid's output to its parent grid.

- :download:`Upscaler Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/upscaler/upscaler_schema.1.0.0.json>`
- :download:`Upscaler Blueprint Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/upscaler/upscaler_schema.1.1.0.json>`
- :download:`Upscaler Blueprint Schema v1.1.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/upscaler/upscaler_schema.1.1.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.


Compress Blueprint
~~~~~~~~~~~~~~~~~~

The `compress` blueprint compresses the data files of a finished run in place.

- :download:`Compress Blueprint Schema v1.1.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/compress/compress_schema.1.1.0.json>`
- :download:`Compress Blueprint Schema v1.1.1 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/compress/compress_schema.1.1.1.json>`:
  declares the optional ``$schema`` key that names the schema a blueprint follows.


Flux Correction Blueprint
~~~~~~~~~~~~~~~~~~~~~~~~~

The `flux_correction` blueprint names the offline run whose barotropic flux correction is built.

- :download:`Flux Correction Blueprint Schema v1.0.0 <https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/docs/schemas/bp/flux_correction/flux_correction_schema.1.0.0.json>`


Forge Blueprint
~~~~~~~~~~~~~~~

The `forge` blueprint (see :doc:`../applications/forge/index`) configures the domain-generation
application that produces UCLA-ROMS blueprints; its JSON schema is not yet published
here.
