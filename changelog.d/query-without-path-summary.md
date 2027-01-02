---
section: Fixed
---
- In a resource without a path summary, a query or an update that names a field after an array (`$d.a[1].b`, `$d[].c`) works again;
  it failed with "Node couldn't be fetched from persistent storage!".
  The same holds if the resource has a name index.
