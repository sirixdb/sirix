---
section: Fixed
---
- JSON array projections now maintain one row per direct element of the declared array,
  including mixed arrays and array replacements. Nested descendants no longer create
  spurious rows or prevent revisions from being committed.
