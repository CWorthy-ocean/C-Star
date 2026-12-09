Resuming a UCLA-ROMS run refuses an executable built from other code or build settings than the run has now, and names what differs.
- When only the machine's modules or library paths have changed since the build, the resume keeps the executable and warns, naming each change.
- A ``make`` setting such as ``TARGET_FLAGS`` exported in your shell is recorded with the build, and C-Star warns once that it changes the build.
