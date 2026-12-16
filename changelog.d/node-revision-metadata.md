---
section: Fixed
---
- **Per-node history now follows committed changes.** Renames and structural
  edits update the affected JSON and XML records. Several edits in a commit
  preserve one link to the previous change. Full REST metadata exposes
  `lastModifiedRevision` and `previousRevision`. Synthetic document key 0 retains its existing storage and zero getter
  semantics and has no node history chain. XML `withMetaData=false` disables
  revision metadata while retaining baseline IDs.
