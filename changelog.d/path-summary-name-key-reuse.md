---
section: Fixed
---
- **Renaming or removing a field or element no longer damages the path summary when two names have
  the same hash code.** With names such as `Aa` and `BB` in one resource, a rename could make a later
  insert fail with `ClassCastException: DeletedNode cannot be cast to PathNode`, or commit a path
  summary with one path twice, wrong reference counts or an empty name. The name dictionary now gives
  up a name only after the path summary has let go of it. A copy of a JSON history that starts after
  one of two such names was removed now finds the other one by name. The storage format is unchanged;
  a resource that already holds such damage is not repaired
  ([write-up](docs/postmortems/path-summary-name-key-reuse.md)).
