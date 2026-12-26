---
section: Fixed
---
- **Exact comparison of two JSON revisions.** The flat diff of `BasicJsonDiff`, the REST
  `/diff` route, `jn:diff` and the MCP diff tool, applied to the first revision, now yields
  the second one in every case, and no operation in it is without effect. The answer for
  neighbouring revisions is the net effect of the commit: it no longer lists changes inside
  inserted, deleted or moved nodes, undone moves or values that were set back, and a
  replaced member that was moved on is reported at its real place. An untouched node is no
  longer reported as deleted and inserted when a node moved into a container before it, and a
  node that keeps its place and gets a new value or name is one update, also when the node
  before it moved away.
  Files of earlier commits are answered the same way; their content does not change.
- **Equal JSON numbers are no change.** `1`, `1.0`, `1.00` and `1e0` are one number for every
  comparison, whatever Java class holds them. The flat diffs and the diff-annotated read now
  agree on it.
- **Diff-annotated reads after a document outgrew its page trie** read in proportion to the
  change and not to the document, and no longer visit records that a commit removed.
- `openapi.yaml` no longer requires `type` in the update of a flat diff; a rename carries
  `name` alone, as it always did.
