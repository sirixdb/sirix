---
kind: row
---
| The scan compared doubles by `Double.compare`, which the engine no longer does: -0.0 was less than 0 in one route and equal in another. | Keep one definition of equality; where a route has its own comparison, bring the values into the form in which both agree. | [Negative zero in conditions](postmortems/negative-zero-in-conditions.md), `ValueRoutesTest` |
