---
section: Fixed
---
- **A process that did not ask for the storage profile no longer prints at exit.** Every JVM that
  wrote a page ended with the line `# [StorageProfile] dump called: enabled=false byKind.size=0` on
  standard output, also in an embedding application and in the CLI. The exit report is now
  registered only when the process starts with `-Dsirix.storage.profile=true`; an explicit
  `StorageProfile.dump()` call still prints.
