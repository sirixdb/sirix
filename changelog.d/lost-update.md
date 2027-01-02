---
section: Fixed
---
- **A change that was reported as saved is no longer missing from the newest revision.** When two writers
  changed one resource at the same time, an updating query returned the resource to the revision it had
  read before it applied its change, and the other writer's change stayed in the history only. Embedded
  queries and the command line were affected as well as the server. A change that names no revision is now
  applied only to the newest revision. When another writer has committed since the query read the
  resource, nothing is written and the engine raises `sdb:SIRIXDBF0008` (`RevisionConflictException`);
  the server evaluates the request again, and answers 409 if the request had already committed something
  ([QRY-814](spec/QRY-query-execution.md#qry-814--an-update-never-drops-a-revision-it-has-not-seen),
  [REST-231](spec/REST-api.md#rest-231--a-successful-change-is-in-the-newest-revision)). A query that names
  an older revision still starts from it. An embedded caller that binds an item of an older revision in
  order to change that revision now says so with `markRevisionRequested()` on the reader. Changes of one
  resource that start from different revisions are refused with `sdb:SIRIXDBF0009` instead of losing one
  of them ([write-up](docs/postmortems/2027-01-lost-update.md)).
- **A query that changes several JSON resources commits all of them.** The automatic commit could skip a
  resource whose writer had the same number as the one before. An embedded caller lost that change, and
  the server saved it without the commit message and timestamp
  ([QRY-812](spec/QRY-query-execution.md#qry-812--the-automatic-commit-saves-every-resource-a-query-changed)).
