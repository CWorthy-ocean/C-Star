Calling ``partition(..., overwrite_existing_files=True)`` on a dataset staged from an already partitioned source, or ``ROMSSimulation.pre_run(overwrite_existing_files=True)``, no longer deletes the source files.
- A dataset partitioned at source is left as it is; asking for a different arrangement raises an error.
