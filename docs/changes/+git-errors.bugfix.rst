A failed ``git ls-remote`` (no network, or no ``git`` on ``PATH``) was reported as an invalid ``checkout_target``; C-Star now says that git failed, with its return code and error output.
- When ``git`` is missing, the message says so and gives the fix, ``conda install -c conda-forge git``.
- ``environment-hpc.yml`` and ``environment-laptop.yml`` now install ``git``.
