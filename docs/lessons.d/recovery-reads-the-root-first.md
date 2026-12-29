---
kind: row
---
| A recovery cut the end of the data file first and read the revision root that it wanted to keep afterwards. A store that this version refuses was changed before the refusal. | Whatever cuts, repairs or deletes reads completely what it is going to keep first. Test every refusal with the state that starts a repair, such as the marker of an interrupted commit, and compare the bytes of the store. | [Recovery cut before the root was read](postmortems/2026-12-29-recovery-cut-before-the-root-was-read.md), `UnknownReferenceSlotConformanceTest` |
