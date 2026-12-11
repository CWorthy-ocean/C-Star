``cstar workplan submit --resume`` now starts a failed UCLA-ROMS step over when its working directory was never staged, for example when it was cancelled while queued, instead of failing to attach to it.
- a step whose directory was staged is still resumed, whichever earlier attempt staged it
