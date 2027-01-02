---
kind: row
---
| Several resources were committed in a loop without a transaction over them. A failure in the middle left the remaining writers open with the changes of the query, and the error did not tell that others were saved. | A loop of steps that cannot be undone needs an owner for the steps after the failure, and its error has to name the steps before it. Let every step fail in turn in the test, and compare the report with what is stored. | [Write-up](postmortems/2027-01-failed-commit-left-writers-open.md), `FailedAutomaticCommitTest` |
