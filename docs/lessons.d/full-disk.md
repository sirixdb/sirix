---
kind: row
---
| A disk that filled up in the middle of a commit cost the whole resource: a short write was taken for a complete one, a `PrintStream` swallowed the error of the index catalogue, and a writer that a failed cleanup had ended could not be closed. | Inject faults below the engine, at the file system, and let every operation of a commit fail in turn: refused, cut short, and full from there on. After each one reopen the store and compare it with the list of the commits that returned. Never write a file of a commit through an object that hides errors. | [Full disk](postmortems/2026-12-25-full-disk-keeps-the-resource-closed.md), `FailedWriteConformanceTest`, `FullDiskTest` |
