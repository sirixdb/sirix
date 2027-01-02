---
kind: row
---
| A lazy result was read once to collect the updates and again to write it out, so an updating query ran twice, the second time after its commit. | A result that is read after its side effects were applied has to be a value, not a recipe. Count the calls of a function with a side effect; an equal answer does not show that it was computed once. | [Write-up](postmortems/2027-01-updating-query-evaluated-twice.md), `UpdatingQueryEvaluationTest`, `UpdatingQueryAnswerHttpTest` |
