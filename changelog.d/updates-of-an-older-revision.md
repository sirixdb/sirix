---
section: Fixed
---
- **Several updates of an older revision.** A query that updates a revision other than the newest one keeps all of its
  updates; before, only the last one was in the new revision. Updates that build on two revisions of one resource, or on
  another revision than uncommitted changes do, are refused with `sdb:SIRIXDBF0009` instead of dropping one side.
