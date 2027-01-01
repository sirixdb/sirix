---
section: Fixed
---
- **`group by` ends for any number of groups.** A grouping by a text field with more than 4,096 different values and
  without an `order by` never ended ([QRY-206](spec/QRY-query-execution.md#qry-206--a-grouping-answers-for-any-number-of-groups)).
  In resources that compress their texts it returned the compressed bytes as keys. Grouping by several fields that no
  record holds, or whose first one no record holds, now answers instead of failing. Grouping by a field that holds an
  array or an object raises `FOTY0012`; it took the first element of an array for the value.
- **`sum`, `avg`, `min`, `max` and `group by` behind `some … satisfies` over an array select the right records**
  ([QRY-207](spec/QRY-query-execution.md#qry-207--a-membership-test-decides-alike-in-front-of-every-result)). They
  answered 0 or nothing. A tested array with an element that is no text before the first match now raises the type
  error of the language, for `count` too.
