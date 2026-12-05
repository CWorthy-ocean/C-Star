Forge no longer reuses an input file left truncated by a killed job, or made with settings the blueprint has changed since; it regenerates those inputs.
- A failed Forge step run again keeps the inputs it finished and regenerates the rest.
- A Forge step directory from an earlier C-Star is reused once as it is, with a warning; pass ``--clobber`` if one of its inputs may be incomplete.
- Changing only a Forge blueprint's end date keeps its grid, initial conditions and tidal forcing, and regenerates the rest.
