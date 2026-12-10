``cstar blueprint submit --pre-run`` and ``cstar workplan submit --pre-run`` wait for the preparation to finish, so the submit that follows is no longer refused while the pre-run is still running.
- if a step is not prepared, the command names it and exits with an error
- Ctrl-C stops the wait, not the pre-run; ``cstar run status`` shows when it has finished
