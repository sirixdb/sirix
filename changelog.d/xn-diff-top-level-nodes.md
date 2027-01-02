---
section: Fixed
---
- **`xn:diff` and the XML diffs see the nodes beside the root element.** On a resource with node hashes
  they ended at an unchanged first top-level node and reported no difference for a comment or a
  processing instruction behind it. A script for a new root element replaces the old one; before, it
  could insert the new one first, which no document accepts
  ([QRY-901](spec/QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second),
  [write-up](docs/postmortems/xn-diff-top-level-nodes.md)).
