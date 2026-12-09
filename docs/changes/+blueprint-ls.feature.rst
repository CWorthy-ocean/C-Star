``cstar blueprint ls`` lists the blueprints in your catalog and the UCLA-ROMS blueprints your Forge runs generated, with where each one came from.
- ``-a ucla_roms`` lists only the UCLA-ROMS ones, and ``--format json`` prints the list for scripts.
- A generated blueprint's status says whether the forge blueprint it came from still matches your catalog.
- ``LayeredCatalog.blueprint_outputs`` now also finds Forge runs of blueprints outside the catalog, and each result carries the blueprint's ``name``.
