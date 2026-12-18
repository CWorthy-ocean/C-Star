``cstar blueprint check`` resolves a blueprint's relative ``location`` paths as a run does before the application checks them: against the blueprint file's folder, or the working directory for a blueprint given as a URL.
- A relative location found only beside the working directory, which a run refuses, is now refused by the check too.
