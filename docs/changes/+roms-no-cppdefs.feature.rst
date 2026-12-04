C-Star builds and runs ucla-roms 0.17.0 (today ucla-roms ``main``), which has no ``cppdefs.opt``: MARBL and ParallelIO follow ``code.marbl`` and ``partitioning.use_pio``, and Forge writes its compile-time settings into the namelist.
- ``code.compile_time`` in a ``ucla_roms`` blueprint is optional from 0.17.0 (blueprint schema 3.4.0) and still required for earlier releases.
- A 0.17 namelist may leave out every group but the eight ucla-roms requires; C-Star fills the rest with the release's defaults.
- Before building, C-Star stops when the namelist disagrees with the blueprint (``param_settings.mpi_masking``, ``cdr_frc_settings.cdr_source``, ``use_marbl``) or the compile-time code still holds a ``cppdefs.opt``.
