On a cluster whose compute nodes cannot compile, such as Elja, ``cstar workplan submit`` and ``cstar blueprint submit`` build UCLA-ROMS on the login node before they queue any job.
- A system file says so with ``compute_node_builds: false`` on a toolchain (system file schema 1.1.0); files written for 1.0.0 load unchanged, and ``cstar system check`` reports the setting.
- There, submit refuses before queueing a step that could only compile in its job, such as a UCLA-ROMS step whose blueprint a Forge step in the same workplan writes, and says what to do.
