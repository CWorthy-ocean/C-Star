``--resume`` no longer continues from a restart file that a cancelled, timed-out or crashed step left half written; ucla-roms stopped at start-up on one, and the experimental GPU model started a timestep early.
- It continues from the previous complete restart instead, and a warning names the short file and how many records it holds (ROMS needs two).
