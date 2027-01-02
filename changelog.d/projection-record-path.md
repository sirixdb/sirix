---
section: Changed
---
- **A JSON projection index is refused when its root path does not end in an array.** The rows of a
  projection are the elements of an array, as in `/[]`, `/records/[]` or `/a/[]/b/[]`. A path such as
  `/records` or `/a/[]/b` is refused by `jn:create-projection-index`, REST (400), the command line,
  `IndexDefs`, `ProjectionSpec` and the index controllers, before anything is written. The message
  names the path, the reason and an example. XML projections are not affected.
- **Building a JSON projection reads only the way to its records.** An object without a name on that
  way, such as the root of `{"records":[...],"other":[...]}`, made the build read every node of the
  document. A descendant path such as `/[]//[]`, which also selected arrays within such objects, could
  lose their records without an error: they are now found.
- **A query over an array answers nothing for an object at its place.** In `{"a":{"v":7}}`,
  `sum(for $r in $d.a[] return $r.v)` gave 7, because the field of the object was read as the field of
  an array's elements. It now gives 0, as the document says. The same holds for filtered counts,
  sums and groups.
- **An index defined before a load has a row for a nested array that comes first.** A projection over
  `/a/[]` that was given before the load of `{"a":[[1],{"v":2}]}` made the load fail with "emitted 1
  rows for 2 records". If the nested array was the only element, as in `{"a":[[1]]}`, the load
  succeeded without its row, and the next change of the document could not be committed.
