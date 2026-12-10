.. _runs-reusing-builds:

Reusing UCLA-ROMS builds
========================

A UCLA-ROMS step does not compile the model when C-Star already holds a build
of the same code with the same build settings. Each build is kept in
``<cache home>/builds/ucla_roms/`` (the cache home is ``~/.cache/cstar``
unless ``CSTAR_CACHE_HOME`` says otherwise), and a step copies a matching one
into its own directory. You do nothing to turn this on; it applies to every
job of ``cstar workplan submit`` and ``cstar blueprint submit``, and to
``cstar blueprint run``. The step's log says which it did:

.. code-block:: text

   Adopted the ROMS build from <cache home>/builds/ucla_roms/<build>

or, when the cache has no match, that the step compiles:

.. code-block:: text

   The build cache holds no ROMS build for this key

A step that compiles shares its build afterwards, so the next step or run with
the same code and settings finds it:

.. code-block:: text

   Shared the ROMS build in the build cache at <cache home>/builds/ucla_roms/<build>

Only ucla-roms 0.17 and later share builds. A step that reuses a build holds the executable and the programs
C-Star runs to join output, not the model source checkouts.

One build per run
-----------------

A workplan run keeps one build for each combination of code and build
settings, so every step with the same code and settings uses the same
executable, even if the machine's modules or compiler change while the run is
in progress. A step that asks for other code or settings (another ucla-roms
version, MARBL or ParallelIO on or off, a debug build) gets its own build.

If the run's build can no longer be used, because the cache was emptied or a
library it links is gone, the next step builds or finds a new one, and the
rest of the run uses that one:

.. code-block:: text

   The run's pinned ROMS build <build> cannot be used: <reason>. This step uses a fresh one and the run's pin moves to it.

Compiling afresh
----------------

To compile again for one submission, for example when a run should pick up a
module update rather than keep its build, add ``--rebuild``:

.. code-block:: console

   cstar workplan submit my_workplan.yaml --rebuild

The first step that builds replaces the cached build, and the run's later
steps use the new one. ``cstar blueprint submit`` takes ``--rebuild`` too.

To turn the build cache off, set ``CSTAR_DISABLE_BUILD_CACHE=1``. Every step
then compiles its own build and uses nothing from the cache:

.. code-block:: console

   CSTAR_DISABLE_BUILD_CACHE=1 cstar workplan submit my_workplan.yaml

See :doc:`../getting_started/configuration` for the other settings.

Disk use
--------

Each cached build is about 130 MB, in ``<cache home>/builds/ucla_roms/``.
Deleting a build there costs only time: the next job that needs it compiles
one and shares it again, and a run that was using it moves to the new one.
