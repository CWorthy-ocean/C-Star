On Elja, C-Star now submits only to the Intel CPU partitions, because Open MPI crashes at start-up on the AMD nodes.
- ``128cpu_256mem`` is no longer accepted in ``CSTAR_SLURM_QUEUE``; ``short`` and ``long`` now are.
- A job puts at most 48 tasks on a node, so it fits both Intel node sizes.
