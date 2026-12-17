.. _runs-pre-run-resume:

Pre-run and resume for UCLA-ROMS runs
=====================================

A UCLA-ROMS run does a lot before the model starts: it stages inputs,
clones and compiles the model code, partitions the inputs and generates the
namelist. Most of the ways a run can go wrong show up in those stages, and
on a cluster they would otherwise show up only after the job has waited in
the queue. The model run itself can also be lost part way through, to a
walltime limit or a node failure, with hours of restarts already on disk.
Two options address these: ``--pre-run`` does everything up to the launch
and stops, and ``--resume`` picks a run up from where it left off. Both
exist for ``cstar blueprint run``, ``cstar blueprint submit`` and
``cstar workplan submit``.

.. _workplan_pre_run:

Pre-run: prepare everything, launch nothing
-------------------------------------------

``--pre-run`` performs every stage before the model launch (staging inputs,
cloning and compiling the codebases, partitioning inputs when ParallelIO is
not in use, and generating and validating the namelist) and then exits
successfully without launching ROMS. It catches missing or malformed
inputs, compile failures and namelist errors without waiting in a scheduler
queue, and it moves cloning and compilation out of the eventual allocation.
A step reuses a matching build from the build cache instead of compiling; see
:doc:`reusing_builds`.
Unlike ``cstar workplan check``, it is not free of side effects: it writes
the full working directory, which can hold many GB of staged inputs.

For a single blueprint on a cluster:

.. code-block:: console

   cstar blueprint submit my_blueprint.yaml --pre-run
   cstar blueprint submit my_blueprint.yaml

The first command prepares the working directory on the login node and
waits for it to finish; if the preparation fails, it says so and lists the
step's log. The second,
under the same run ID, attaches to the prepared directory, reusing the staged
inputs, compiled executable and partitions, and launches the model in a
scheduler job.

If you stop the first command early (Ctrl-C, or a dropped connection), the
preparation carries on in the background. Wait until ``cstar run status
<run-id>`` shows the step *Done* before you submit again: a submit is refused
while the preparation is still running.

On a laptop or workstation, or inside an allocation, the same pair is:

.. code-block:: console

   cstar blueprint run my_blueprint.yaml --pre-run
   cstar blueprint run my_blueprint.yaml --resume

which launches the model where the second command runs. ``--pre-run``
cannot be combined with ``--resume``; combined with ``--clobber`` it starts
the preparation from scratch.

For a workplan:

.. code-block:: console

   cstar workplan submit my_workplan.yaml --pre-run
   cstar workplan submit my_workplan.yaml

The second command uses the same run ID, derived from the workplan ``name``
as usual (or pass the same ``--run-id`` to both). The orchestrator records
on each step that it was prepared; on the second command it re-launches
those steps, which attach to the prepared directories and launch the model
inside the scheduler job.

During a pre-run every step runs locally, even on a system with a job
scheduler, so the command is suitable for a login node; it waits until every
prepared step has finished, as for a single blueprint. Steps that cannot
be prepared are skipped and reported with the reason:

- the step's application does not support pre-run (for example ``forge`` or
  ``hello_world``);
- the step's blueprint is produced by another step (``blueprint: {from_step:
  ...}``);
- one of the step's directives (``continue-from``, ``nest-from`` or
  ``carbonate-sensitivity-from``) takes its input from another step's output.

Every step downstream of a skipped step is skipped as well, since a
``depends_on`` edge may carry data the planner cannot see. Skipped steps run
from scratch on the second command, exactly as they would without a
pre-run. In a typical Forge-then-simulate workplan this means the pre-run
prepares nothing, because the simulation's blueprint comes from the Forge
step; the pre-run earns its keep on workplans whose blueprints exist up
front.

The same run ID also works after a failed real run: fix the cause and
submit the workplan again with ``--pre-run``, and the failed steps are
prepared again from scratch on the login node. To re-prepare steps that
already succeeded, add ``--clobber all`` (or ``--clobber <step-name>``).

Two things a pre-run does not do. When a step uses ParallelIO, the inputs
are not partitioned, so the pre-run only validates them and preparation is
light. And ROMS itself is not started, so errors that only surface when
ROMS opens its boundary or tide files, or writes its first restart, are not
caught. Future work is planned to expand pre-run capabilities to include ROMS
start-up.

Resume: continue from the last restart
--------------------------------------

If a run is lost or interrupted mid-execution, ``--resume`` continues it in
place from the blueprint's working directory, rather than starting over.
For a single blueprint:

.. code-block:: console

   cstar blueprint run my_blueprint.yaml --resume

A resumed UCLA-ROMS run reuses the codebases, compiled executable, staged
inputs and partitions already in the working directory, and continues from
the last usable restart file the previous attempt wrote. When no complete restart was written, it starts from the original
initial conditions. Its namelist is written for the ucla-roms version the
executable was compiled from, even if you have upgraded C-Star since.
``--resume`` cannot be combined with ``--clobber``, and
only applications that declare themselves resumable accept it (today,
``ucla_roms``).

For a workplan, ``--resume`` re-enters the run and continues every failed
step in place:

.. code-block:: console

   cstar workplan submit my_workplan.yaml --resume

A blueprint you submitted resumes the same way, in a new scheduler job:

.. code-block:: console

   cstar blueprint submit my_blueprint.yaml --resume

Failed steps whose application supports resume continue from their last
usable restart. Failed steps of other applications, and steps that never
started because a step they depend on failed, are cleared and run again from
scratch, with a warning; a failed Forge step keeps the inputs it finished.
Completed steps are reused.

Resume and clobber are the two ways to handle a failed step when a run is
re-entered, and they cannot be combined on one step. The default, without
either, is to run a failed step again from scratch; see
:doc:`monitoring`.

.. _resume_scheduler_settings:

Change the walltime, queue or account when you resume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A resumed step is submitted with the scheduler settings in effect when you
resume, so you can give the rest of a run a shorter walltime, or move it off a
queue whose nodes failed. Change each setting where you set it.

A setting from your shell or configuration file
(``CSTAR_SCHEDULER_MAX_WALLTIME``, ``CSTAR_SCHEDULER_QUEUE``,
``CSTAR_SCHEDULER_ACCOUNT`` and their ``GPU`` counterparts) is read again at
every resume:

.. code-block:: console

   CSTAR_SCHEDULER_MAX_WALLTIME=02:00:00 cstar blueprint submit my_blueprint.yaml --resume

A setting in the workplan, under a step's ``compute_overrides.scheduler`` or
the workplan's ``compute_environment.scheduler``, changes when you edit it and
resume with the edited workplan:

.. code-block:: yaml

   steps:
     - name: roms_run
       application: ucla_roms
       blueprint: my_blueprint.yaml
       compute_overrides:
         scheduler:
           max_walltime: "02:00:00"

.. code-block:: console

   cstar workplan submit my_workplan.yaml --resume

Only ``max_walltime``, ``queue_name`` and ``account_name`` may differ from the
workplan the run started with; any other edit is refused. The run keeps the
new values: a later resume uses them unless you resume with a workplan that
sets others, such as the original one.

Before anything is queued, C-Star checks each step it is about to submit
against the system's queues and their walltime limits. A step that is still
running keeps its job and its old settings, and so does a queued step unless a
step it waits on is submitted again. See :ref:`configuration_precedence` for
which setting wins when several are given.
