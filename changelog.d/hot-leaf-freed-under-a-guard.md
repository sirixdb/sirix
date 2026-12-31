---
section: Fixed
---
- **An index page is no longer freed while it is being read, and a commit no longer loses index entries
  that way.** If one reader finished with an index page at the very moment another began and the page was
  evicted, the second could read the bytes of another page. For a query that meant a wrong answer; for a
  commit under the default versioning it could mean index entries missing from the new revision and all
  later ones, without an error. The documents themselves were never affected, and older revisions keep
  their entries. The race is a few instructions wide and was found by model checking, not reported from
  use; the released 1.0.0 betas have the wrong read, not the loss. If an index misses entries that an
  older revision has, build it again
  ([write-up](docs/postmortems/hot-leaf-freed-under-a-guard.md)).
