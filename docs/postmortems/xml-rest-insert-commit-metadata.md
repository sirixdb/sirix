# Bug: the XML insert modes dropped the commit message and timestamp

- Fix / issue: no issue of its own; the handler was changed last for the conditional-write token
  ([#1614](https://github.com/sirixdb/sirix/issues/1614)).
- Symptom: `POST /{database}/{resource}?nodeId=N&insert=asFirstChild&commitMessage=m&commitTimestamp=t`
  on an XML resource answered 200 and published a revision without the message and with the server's
  clock. The same held for `asLeftSibling` and `asRightSibling`. `replace` and every JSON mode recorded
  both. Nothing told the client, and a read by commit time then finds the wrong revision.
- Trigger: any XML update in an insert mode with either parameter.
- Root cause: `insertSubtreeAsFirstChild(reader)` and its siblings commit by themselves, without
  arguments, unless they are called with `XmlNodeTrx.Commit.No`. Each insertion mode received the
  message and the timestamp and was free not to pass them on, and three of four did not. The commit
  contract was a detail of the engine call instead of a step of the handler. The fix for `replace`
  ([write-up](xml-rest-replace-uncommitted.md)) added a commit to that one mode and left the others.
- Fix: a mode only stages its change; one function stages and then commits with both values, so a mode
  cannot publish anything itself. The update still publishes one revision: its writer is opened
  without automatic commits, so a large subtree had no intermediate commits before and has none now.
- Consequences handled with it: the insert modes now pass the timestamp to the engine, which refuses one
  in the future or on a resource without custom timestamps with an exception the server answers as 500.
  Both formats now refuse it with 400 before the writer is admitted. An insert at an attribute or a
  namespace did nothing and answered 200; with an explicit commit it would publish a revision without a
  change, so it is a 400.
- Same cause elsewhere: `create xml` of the command line committed the data without the message and then
  committed a second, unchanged revision with it. It now stores one revision, as `create json` does.
- Why tests missed it: the insertion-mode tests of the update route looked at positions, tokens and
  revision numbers, not at what the revision recorded, and no test compared the two formats.
- Regression test: `RestMethodParityTest.everyWriteRecordsTheCommitMetadataOfTheRequest` compares `PUT`,
  every insertion mode and `DELETE` for JSON and XML in one table; before the fix the six XML insert rows
  read `revisions 2 at clock ''` instead of `2 at given 'the message'`.
  `UpdateCommitMetadataProperty` does the same for random messages and instants, and `CreateCommitTest`
  covers the command line. All failed before and pass after. Run with
  `./gradlew :sirix-rest-api:offlineTest --tests '*RestMethodParityTest' --tests '*UpdateCommitMetadataProperty'`
  and `./gradlew :sirix-kotlin-cli:test --tests '*CreateCommitTest'`.
- Lesson: an engine call with an implicit commit takes the commit out of the caller's hands; stage with
  it switched off and commit in one place, and assert what a revision recorded, not only that it exists
  ([LESSONS](../LESSONS.md)).
