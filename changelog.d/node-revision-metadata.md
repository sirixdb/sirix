---
section: Fixed
---
- **Per-node history now follows committed changes.** Renames and structural
  edits update the affected JSON and XML records. Several edits in a commit
  preserve one link to the previous change. Full REST metadata exposes
  `lastModifiedRevision` and `previousRevision`. The compact document-root
  encoding now includes both revisions and requires freshly written data.
