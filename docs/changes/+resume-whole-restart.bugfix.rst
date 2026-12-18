``--resume`` no longer continues from a restart file that a cancelled, timed-out or crashed step left half written; ucla-roms stopped at start-up on one, and the experimental GPU model started a timestep early.
- It continues from the previous complete restart instead, with a warning naming the file it skipped.
- A restart is complete when it holds both records ROMS starts from, one time step apart; with a ucla-roms that writes each record's time last (ucla-roms#574), this also catches a ParallelIO run killed while writing a restart.
