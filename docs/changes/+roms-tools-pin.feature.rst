Forge blueprints can pin the roms-tools release that generates their inputs (``code.roms_tools.version``); a different installed roms-tools stops ``cstar blueprint check``, workplan submission and the Forge run before any data is staged.
- A different patch release of the pinned version, or a blueprint with no pin, only warns.
- ``cstar blueprint pin PATH`` records the installed roms-tools (or ``--roms-tools VERSION``); the wizard pins new blueprints and has a **Pin to installed roms-tools** button.
- Forge blueprints are now version 13: a file saved by this release is refused by older C-Star installs with an "upgrade cstar-ocean" message.
