
Support Machines
================

C-Star aims to be deployable on a wide range of HPC systems, but configuration
is needed on each system. This process is becoming more automated over time.

Here are the current systems where we have tested so far. Some systems have support
for building and running UCLA-ROMS via C-Star, but have not been tested or are not
yet supported for full workplan orchestration.

+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| Name of system                                                                       | UCLA-ROMS  | Orchestration Support   | GPU jobs       |
|                                                                                      | build/run  |                         |                |
|                                                                                      | support    |                         |                |
+======================================================================================+============+=========================+================+
| `Anvil (RCAC) <https://www.rcac.purdue.edu/anvil>`__                                 | ✅         | ✅                      | ❌ (planned)   |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Bouchet (YCRC) <https://docs.ycrc.yale.edu/clusters/bouchet/>`__                    | ✅         | ✅                      | ❌             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Derecho (NCAR)                                                                      | ✅         | Untested (PBS)          | Untested       |
| <https://ncar-hpc-docs.readthedocs.io/en/latest/compute-systems/derecho/>`__         |            |                         |                |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Elja (IRHPC) <https://wiki.irei.is>`__                                              | ✅         | ✅                      | ❌             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Expanse (SDSC) <https://www.sdsc.edu/support/user_guides/expanse.html>`__           | ✅         | Untested                | ❌             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Oscar (Brown CCV) <https://docs.ccv.brown.edu/oscar>`__                             | Untested   | Untested                | ❌             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Perlmutter (NERSC) <https://docs.nersc.gov/systems/perlmutter/architecture/>`__     | ✅         | ✅                      | ✅             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| `Stampede3 (TACC) <https://docs.tacc.utexas.edu/hpc/stampede3/>`__                   | ✅         | ✅                      | Untested       |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| MacOS ARM64 (Apple Silicon)                                                          | ✅         | ✅                      | ❌             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+
| Linux (x86_64 and aarch 64)                                                          | ✅         | ✅                      | ❌             |
+--------------------------------------------------------------------------------------+------------+-------------------------+----------------+

Perlmutter's GPU modules were verified on the machine. GPU runs on Anvil are
planned for a later release: its GPU partitions are registered, so a GPU job can
be submitted with a ``<allocation>-gpu`` account, but this is untested and C-Star
has no GPU build toolchain there yet.

Oscar support is a first cut written from the public documentation. A user on the
machine has supplied its module stack, compilers, library variables and SLURM
setup, and the ``/oscar/home`` mount C-Star recognises it by, but no ROMS build has
run there yet. Set ``CSTAR_SYSTEM=oscar`` if C-Star does not recognise the machine.

Derecho uses PBS. ``cstar blueprint submit`` and ``cstar workplan submit``
queue each step as a PBS job, and a step waits for the steps it depends on
(``-W depend=afterok``). This has not yet been tried on Derecho. Set
``CSTAR_SCHEDULER_ACCOUNT`` to your project code (see
:doc:`../getting_started/configuration`).
On Derecho, every step runs on whole nodes in the ``main`` queue, so a
single-process step such as Forge or compress is charged a full node (128
core-hours per hour). Derecho's GPU toolchain, for ``ucla_roms_gpu`` steps on its
A100 nodes, is written from the roms-marbl-gpu build recipe and NCAR's
documentation and has not yet run through C-Star; GPU steps are charged to a
project's GPU allocation.

.. _machines_unlisted:

On a cluster that isn't listed
------------------------------

C-Star treats a cluster that isn't named in the table like a Linux
workstation, and usually warns that it doesn't recognise the system. It builds
UCLA-ROMS with the compilers, MPI and netCDF from your conda environment, so
install ``cstar-ocean-standalone`` (see :doc:`../getting_started/installation`).
It submits no jobs: ``cstar blueprint submit`` and ``cstar workplan submit`` run
every step on the node where you start them.

So run your blueprints inside an allocation rather than on a login node (on a
PBS cluster, start one with ``qsub -I``):

.. code-block:: console

   salloc --nodes=1 --time=02:00:00     # plus your site's account and partition
   cstar blueprint run my_blueprint.yaml

If your cluster is in the table but C-Star didn't recognise it, for example on
a new login node, give its name in lowercase. To keep the workstation setup and
stop the warning, give the generic name the warning shows instead:

.. code-block:: console

   cstar env set CSTAR_SYSTEM perlmutter       # a system from the table
   cstar env set CSTAR_SYSTEM linux_x86_64     # the generic name on most clusters

``cstar env show`` prints the system in use.

To submit jobs from the login node and have C-Star load your site's modules,
describe the cluster in a system file: see :doc:`describe_cluster`. It takes
an existing machine's file as a starting point, and you can share it with your
group or contribute it.
