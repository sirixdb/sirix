# A stale node hash did not identify the failed header

- **[Issue #1386](https://github.com/sirixdb/sirix/issues/1386).** The server returned 400
  for a stale node hash but only suggested that someone might have changed the resource.
- **Trigger.** Update or delete a non-root JSON or XML node with a stale hash in
  `If-Match` or its legacy request alias `ETag`.
- **Root cause.** The shared hash check used a generic argument error on mismatch.
  The failure handler passed its text through. Only the missing-header path named the
  precondition, so clients could not identify the failed check from the stale response.
- **Why tests missed it.** The stale delete check asserted a fragment of the generic text.
  The update test covered omission alone.
- **Regression.** `MissingNodePreconditionTest` covered this until the node-hash precondition was retired for the revision token. Run its successor: `./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.crud.ConditionalWriteTokenTest`.
  Both formats failed the new message assertion on both routes before the fix. The tests
  also check the JSON error object, unchanged revision and target, and a valid delete retry.
- **[Lesson](../LESSONS.md).** Check the identity and reason of each failed precondition
  at the HTTP boundary, including legacy header aliases.
