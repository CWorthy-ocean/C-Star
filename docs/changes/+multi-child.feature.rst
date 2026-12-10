A parent grid can now have several named child grids, and its run writes each child's boundary data under the child's name.
- A Forge blueprint lists them by name in ``domain.children``, with one shared ``nest_period``; the wizard adds them with **+ Add child grid**.
- ``nest-from`` takes ``child_name`` to read that child's ``<name>_bry.*.nc`` files; it can be left out when the parent has one child.
- A name starts with a letter and uses letters, digits and ``-``, at most 20 characters (12 without ParallelIO on ucla-roms before 0.17.1); more than one child needs ucla-roms 0.12.0 or later, which reads up to eight; the experimental GPU model reads one.
- In the wizard, a child row's **Save domain spec** saves the child with this grid as its parent; picking that spec loads the child with its parent filled in. The nesting previews warn when a child's cells are more than 4 times finer than its parent's in x or y.
