ROMS simulations now refuse requested run durations that are not an integral number of effective time steps (within 0.5 microseconds), instead of silently shortening the run.
- Set a compatible ``end_date`` or ``time_stepping.dt``. Explicit ``time_stepping.ntimes`` overrides retain their existing behavior.
