``--resume`` no longer continues from a restart file that a cancelled, timed-out or crashed step left half written; ucla-roms stopped at start-up on one, and the experimental GPU model started a timestep early.
- It continues from the previous complete restart instead, with a warning naming the file it skipped.
- A restart is complete when it holds both records ROMS starts from, one time step apart. A ParallelIO run killed while writing a restart can still leave one that looks complete, until a ucla-roms release writes each record's time last (ucla-roms#574).
