The ``cstar-system`` agent skill now adds parallel-netCDF, where the site has one, to the system files it writes: runs with ``partitioning.use_pio: true``, including those Forge writes with its default model, need it.
- If your system file sets no ``PNETCDFHOME``, add it to the file or export it in your shell before submitting such runs.
