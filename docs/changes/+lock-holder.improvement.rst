When C-Star waits on a repository-cache, build-cache or build-pin lock, its waiting and timeout messages now name the process the lock file records as holding it, or say that process has exited.
- While it holds the lock, a process records its host, PID, start time, command and scheduler job in the lock file, and empties it on release.
