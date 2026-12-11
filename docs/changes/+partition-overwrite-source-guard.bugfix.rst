Calling ``partition(..., overwrite_existing_files=True)`` on a dataset staged from an already partitioned source, or ``ROMSSimulation.pre_run(overwrite_existing_files=True)``, no longer deletes the source files.
- A dataset partitioned at source is left as it is; asking for a different arrangement raises an error.
- The previous pieces are now backed up beside the pieces by renaming them, never copying, so an interrupted overwrite cannot replace an intact piece with a partial one. If a piece cannot be restored, the backup directory is kept and named in the error.
- For a dataset partitioned at source, ROMS now reads the staged copies rather than the source files.
