Removed: the ``cstar workplan`` and ``cstar wp`` spellings of the run verbs (``status``, ``log``, ``gather``, ``path``, ``cd``, ``ls``, ``list``); use ``cstar run <verb>``.
- Each old spelling stops with an error naming the ``cstar run`` command.
- The ``cstar env shell-init`` function changes directory only for ``cstar run cd``; regenerate it after upgrading.
