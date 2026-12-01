Forge writes a progress bar as one line about every 10 seconds plus its final state, instead of every redraw, in the wizard's log, a step's ``forge.out`` and SLURM logs.
- A terminal still shows the live bar.
- Forge's ``forge_<timestamp>.log`` records the same lines, including where a bar stopped if the run fails.
