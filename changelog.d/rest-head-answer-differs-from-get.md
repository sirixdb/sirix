---
section: Fixed
---
- **HEAD answers the status, `Content-Type` and `ETag` of the same GET.** `HEAD /{database}/{resource}` now serves the stored format under any `Accept` GET serves (it answered 404 or 500), sends `Content-Type`, and refuses with 400 every body, result-window, `snapshot` or `If-Match` parameter GET refuses. On both methods, and on an update, a database or resource that does not exist answers 404 instead of 500, and a revision that retention pruned answers 410 instead of 500, on the history, diff and path-summary routes too. A HEAD with a malformed `maxLevel` or `startNodeKey` answered 200 before and is now a 400 ([REST-203](spec/REST-api.md#rest-203--serialization-revision-selection), [REST-209](spec/REST-api.md#rest-209--error-status-and-safe-response)).
