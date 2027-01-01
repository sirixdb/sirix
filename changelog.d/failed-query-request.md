---
section: Security
---
- **A query sent to the server that fails or is refused saves nothing it has not committed itself.** When
  a function of the query had opened the writer of a JSON resource, for example by creating an index, and
  a later step failed, the changes made before that step were saved although the request was answered with
  an error. The server now rolls them back before it closes the stores of the request
  ([REST-230](spec/REST-api.md#rest-230--a-query-request-that-fails-saves-nothing)). Successful requests,
  embedded queries and the command line are unchanged. The index functions now say that `sdb:commit` saves
  an index a query creates without changing anything else
  ([write-up](docs/postmortems/2027-01-failed-query-request-saved-a-change.md)).
