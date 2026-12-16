---
kind: note
---
## Traverse publicly accepted depths iteratively

An internal traversal cannot assume shallow input when public iterative insertion accepts
arbitrary nesting. Use reusable primitive scratch for reverse ancestor walks, and exercise
both retained and removed records through synchronous and frozen commit paths. Check the
published sidecar against the constructed document's path. See
[the deep-path postmortem](postmortems/deep-epoch-paths.md).
