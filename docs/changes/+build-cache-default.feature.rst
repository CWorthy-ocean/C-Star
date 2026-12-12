UCLA-ROMS steps reuse a matching build from the build cache instead of compiling, and a step that compiles ucla-roms 0.17 or later shares its build for later steps and runs (see :ref:`runs-reusing-builds`).
- A workplan run keeps one build for each combination of code and build settings, even if the machine's modules change during the run.
- ``--rebuild`` on ``cstar workplan submit`` and ``cstar blueprint submit`` compiles afresh for one submission and replaces the cached build.
- ``CSTAR_DISABLE_BUILD_CACHE=1`` makes every step compile its own build, without the cache.
