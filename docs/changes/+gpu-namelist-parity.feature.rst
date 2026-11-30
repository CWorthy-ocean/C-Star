GPU runs (``ucla_roms_gpu``) can use roms-marbl-gpu ``main`` (provisionally v0.2.0), which reads the ucla-roms 0.17.0 namelist, so one namelist serves both models; v0.1.3-beta runs are unchanged.
- Pin the branch ``main``: until it is tagged, a commit hash on it resolves to v0.1.3-beta and gets the 0.11.0 namelist, which ``main`` stops on.
- Surface restoring works through ``sflx_corr``, ``qcorrection`` and ``cflx_corr``; C-Star writes ``parallel_io = .true.`` and refuses, before the run, settings the GPU model stops on (``eos``, the LMD switches, open-boundary schemes, ``gamma2``).
- A case moved from v0.1.3-beta keeps its results only with ``numerics_settings.upstream_ts_land_curv = .true.``, since v0.1.3-beta always dropped that curvature term.
