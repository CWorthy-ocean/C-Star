Forge and the blueprint wizard can build inputs and a ``ucla_roms_gpu`` blueprint for roms-marbl-gpu 0.2.0, which is experimental: choose the ModelSpec ``roms-marbl-gpu-0.2.0-default`` (in the wizard, choose roms-marbl-gpu as the **Ocean model**).
- The wizard's Run card sets the GPU tiles, nodes and writer ranks per node; ParallelIO and automatic tiling are not available on the GPU, and Forge refuses roms-marbl-gpu pins older than 0.2.0.
- A ModelSpec names the model code it runs with in ``application`` (ModelSpec schema 2.1.0); a CPU spec leaves it out.
- The workplan builder sizes a GPU step by its GPUs and nodes, and the forge-then-run recipe submits the GPU run.
