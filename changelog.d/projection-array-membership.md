---
section: Fixed
---
- JSON array projections now maintain one row per direct element of the declared array,
  including mixed arrays and array replacements. Nested descendants no longer create
  spurious rows or prevent revisions from being committed.
- Queries over a non-array root no longer aggregate unrelated object fields, and scalar
  comparisons over array-valued fields preserve document execution errors.
