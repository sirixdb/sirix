---
section: Fixed
---
- **XML queries and indexes find names whose hashes collide.** After a store was opened again, a name without a namespace could be taken for one in a namespace with the hash 0, and the prefix and the local name of a new element or attribute could be confused when they had the same hash. A query for `//name`, a path filter, and the PATH, CAS and projection indexes then answered with too little or with the wrong nodes. In XML and in JSON, a field or node that got a name again after another one had been renamed from it to a name with the same hash was counted with the renamed ones. The stored nodes were right.
