---
section: Fixed
---
- **A query whose automatic commit fails in the middle leaves no writer open and says what it saved.** When an
  embedded query changes several resources and the commit of a later one fails, the changes of that resource
  and of the ones after it are rolled back and their writers closed, also a writer the caller held before. The
  new `PartialCommitException` names the resources that are saved, with their revisions, and has the failure as
  its cause ([QRY-814](spec/QRY-query-execution.md#qry-814--a-failed-automatic-commit-leaves-no-writer-and-says-what-it-saved),
  [write-up](docs/postmortems/2027-01-failed-commit-left-writers-open.md)).
