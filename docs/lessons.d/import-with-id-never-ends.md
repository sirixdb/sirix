---
kind: row
---
| A lookup of an attribute moved the cursor to it, and the parent of an attribute is the element it was found on, so a climb to the root never got higher. The edit script behind it had no step for kinds its matching did not know, and lost them. | Put the cursor back in the method that looks something up. Test an import with a time limit and against a model over random trees with every kind of node; a matching may cost identity, and must not be able to cost content. | [Import with an id never ends](postmortems/import-with-id-never-ends.md), `ImportExactnessPropertyTest`, `ImportConformanceTest` |
