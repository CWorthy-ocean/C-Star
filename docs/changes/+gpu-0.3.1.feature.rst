GPU runs (``ucla_roms_gpu``) can use roms-marbl-gpu 0.3.1, which reads the ucla-roms 0.18.0 namelist, so the 0.18 Forge settings apply to them; Forge refuses ``spline`` vertical advection, which the GPU model lacks.

- A roms-marbl-gpu 0.3.0 pin keeps the 0.17.0 namelist, since 0.3.0 stops on ``lmd_vsmooth``, so it takes none of the 0.18 settings and C-Star refuses 0.3.0's own namelist template; pin 0.3.1 instead.
- ``mpdata`` with more than 128 passive tracers, which roms-marbl-gpu 0.3.1 stops on, is refused before the run.
