``--resume`` no longer continues from a restart file that a cancelled, timed-out or crashed step left half written, which made ROMS stop at start-up; it uses the previous complete restart.
- A warning names each skipped restart file and the number of records it holds (ROMS needs two).
