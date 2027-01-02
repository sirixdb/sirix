---
kind: row
---
| The fast route stored every value it could not compare as "missing", so a query that has an error had an answer. The tests compared both routes on documents with one type for each field. | A value that a fast route cannot judge is not a missing value: keep its kind, and give the query to the slow route. Compare two routes on documents in which any field can hold anything, and compare the errors as well. | [`where` in the vectorized route](postmortems/where-in-the-vectorized-route.md), `WhereConditionPropertyTest` |
