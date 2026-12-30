# Bug: a diff whose client left early is computed in full, and XML diffs wait for each other

- Fix / issue: [SRV-7](https://github.com/sirixdb/sirix/issues/1522), REST-310.
- Symptom: a client that closes its connection while its diff request is still being authenticated
  leaves the whole comparison running for nobody. Separately, `xn:diff` of one resource waits until
  the XML diff of any other resource in the process has finished.
- Trigger: hold the authentication of `GET /{db}/{res}/diff` or of a diff-annotated read, close the
  connection, wait until the server knows it is closed, then let authentication complete. For the XML
  half: hold one XML diff in its observer and start a second one of another resource.
- Root cause: both diff handlers learned of a closed connection only from
  `HttpServerResponse.closeHandler`, which they set after authentication. Vert.x 5 calls that handler
  when the connection closes; a handler set on an already closed response is stored and never called.
  The cancellation flag therefore stayed false. For the XML half, `DiffFactory.invokeFullXmlDiff` and
  `invokeStructuralXmlDiff` were still `static synchronized`; the earlier fix of the same lock
  ([write-up](2026-12-diff-request-concurrency.md)) removed it from the JSON entry point only. The
  lock protected nothing: the builder and the diff it creates belong to one call.
- Why tests missed it: `DiffReadConcurrencyTest` closes connections only after a worker has
  started or is about to, when the close handler is already set, and it exercises only JSON diffs.
- Regression test: `DiffEarlyDisconnectTest` closes the connection while authentication is held and
  requires that no comparison starts and no record is read, for the diff-annotated read and the flat
  diff. `ConcurrentXmlDiffTest` holds one XML diff and requires diffs of another and of the same
  resource to finish.
- Before-fix execution: with `.github/scripts/fail_before.py` on the branch of
  [#1717](https://github.com/sirixdb/sirix/pull/1717); both tests fail on its merge base `c51e8e77bc` and
  pass with the fix.
- Lesson: a close handler reports only a close that happens after it is set. Code that registers one
  must also ask whether the connection is closed already, after registering. When a lock is
  removed from one entry point of a family, check the other entry points in the same change.
