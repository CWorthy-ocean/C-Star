Forge turns ``calc_pflx`` on for a parent only when a child sets ``include_pressure_fluxes: true`` (or for sponge tuning); other parents on ``roms-marbl-0.17-default`` no longer compute the pressure fluxes or write ``u_slow``, ``v_slow`` and ``p_slow`` to restart files.
- A ModelSpec or ``run_time_overrides`` that sets ``calc_pflx: true`` still gets it.
