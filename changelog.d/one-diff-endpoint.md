---
section: Changed
---
- **Breaking: one diff endpoint.** `GET /{database}/{resource}/diff?format=tree` answers with the tree of
  the changes between two revisions, with the scope, range and grouping parameters the resource
  read had for `diffAgainst`; without `format` the flat list stays as it was. The resource read
  no longer knows `diffAgainst`. The first bound of a child range is now `firstChildKey` and
  `firstChildSide`, and the answer is a `sirix-diff-tree` object with the root record under `root`. Both forms
  accept a point in time for either revision (`first-revision-timestamp`,
  `second-revision-timestamp`). See the
  [table of the renames](docs/DIFF_READ.md#from-diffagainst-to-formattree) and
  [REST-312](spec/REST-api.md#rest-312--one-diff-route-the-revision-pair-and-the-form-of-the-answer).
