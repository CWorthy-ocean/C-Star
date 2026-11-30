``--clobber`` on a UCLA-ROMS step now deletes the earlier run's files in ``output/``, which were left behind, recorded as the new run's products and read by ``continue-from`` and ``nest-from``.
- This includes a failed workplan step that is rerun when the workplan is submitted again; pass ``--resume`` to continue it instead.
- ``cstar workplan submit`` and ``cstar blueprint submit`` warn first, naming the directory, the number of files and the job; cancel that job and submit again with ``--resume`` to keep them.
- ``--clobber`` refuses, before deleting anything, when a directory it would clear is a symbolic link or not a directory.
