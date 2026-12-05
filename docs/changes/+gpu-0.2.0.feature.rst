GPU runs (``ucla_roms_gpu``) use roms-marbl-gpu 0.2.0 by default, which reads the ucla-roms 0.17.0 namelist, so one namelist serves both models; pin ``v0.1.3-beta`` to keep the 0.11.0 namelist.
- Surface restoring works on the GPU through ``&surface_restoring_settings`` (``restore_sss``, ``restore_sst``, ``restore_dic_alk``); a switch that is on needs its data in the forcing.
- ``rho0`` is read from ``&eos_settings`` at run time on 0.2.0, so changing it no longer rebuilds the GPU model.
- Settings the GPU model stops on (``eos``, ``vmix_scheme``, the open-boundary schemes, ...) are refused before the run; a case moved from v0.1.3-beta keeps its results only with ``numerics_settings.upstream_ts_land_curv = .true.``.
