---
section: Fixed
---
- **An updating query is evaluated once.** It was evaluated again when its result was written out, after the
  commit. A function with a side effect ran twice, an error of the second evaluation was reported for a
  change that was saved, and an index created together with an update was created again. It is now saved
  once, in the revision of the update
  ([QRY-813](spec/QRY-query-execution.md#qry-813--an-updating-query-is-evaluated-once)).
- **Updates of an explicitly committed context are applied once.** A context with the explicit commit strategy
  that ran a second query, or whose query evaluated an update with `bit:eval`, applied the earlier updates to
  the open writer again ([QRY-813](spec/QRY-query-execution.md#qry-813--an-updating-query-is-evaluated-once)).
- **A failed query request says what it had saved.** The answer to a query that fails after it has committed
  something carries `commitOutcome` `"committed"`, beside the status of the error
  ([REST-232](spec/REST-api.md#rest-232--a-failed-request-that-has-saved-something-says-so),
  [write-up](docs/postmortems/2027-01-updating-query-evaluated-twice.md)).
