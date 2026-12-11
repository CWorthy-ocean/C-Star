The output checks now count the upscaling output of a ucla-roms 0.17 run with CDR_LITE tracers and no MARBL, so a run whose only output is upscaling is no longer refused for writing nothing, and its upscaling period is checked against the restart period.
Forge also accepts upscaling output with CDR_LITE-only tracers (no MARBL) from ucla-roms 0.17.
