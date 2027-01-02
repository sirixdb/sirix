---
section: Fixed
---
- **JSON refuses half a surrogate pair.** A string or member name with one was stored as `?`, so two names could become
  one. The call now fails with an `UnstorableTextException` (a `SirixUsageException`) that names the position, and changes nothing; REST answers 400. Commit messages,
  author names and index definitions are checked in the same way. A load that meets one, or bytes that are not UTF-8,
  fails and has to be rolled back (TXN-921).
