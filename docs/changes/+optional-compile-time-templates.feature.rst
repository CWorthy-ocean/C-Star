A Forge blueprint for ucla-roms 0.17.0 or later, or a ucla-roms branch, leaves out ``code.templates_compile_time``, which that code never reads, and the field is optional in ModelSpecs.
- A spec or Forge blueprint pinned to an earlier ucla-roms release still needs it and is refused without it before any input is generated; the bundled ModelSpecs keep it, so an older ucla-roms version set on them still works.
- Forge blueprints are now version 12 and ModelSpecs schema 2.1.0; an older C-Star asks to be upgraded before it reads a version 12 Forge blueprint.
