# Bug: an index that could not be created closes the resource for every later change

- Fix / issue: case 25 of the [loss search](../../LOSS-SEARCH.md); TXN-912, clause 3.
- Symptom: after a failed `jn:create-cas-index` and one more commit, every attempt to open a transaction that writes ends
  with a `NullPointerException`, also after a new start.
- What is lost: no stored value. The resource takes no change any more, and the definition cannot be removed, since that is a
  change as well.
- Trigger: a CAS index of the type `xs:QName`; a CAS or path index in a resource without a path summary; any build of an index that
  fails in the middle, if the transaction commits afterwards.
- Root cause: the definition goes into the catalogue before the build starts, and nothing took it out if the build failed. The commit
  writes the catalogue, and the next transaction that writes sets up a listener for each definition in it.
- Repair: what can never be built is refused before the catalogue knows of it (`requireBuildable`). If a build fails for
  another reason, the definitions it added are taken out again (`buildOrForget`).
- Other places: projection and valid-time indexes check what they need before; vector indexes are not created in this way. The arming
  of a projection index at the start of a load takes its definition out itself. A build that fails after it changed the structure of an
  index asks for a rollback, which loads the catalogue of the last commit.
- Resources that hold such a definition already: not repaired by this. They can be read, and written to a new resource.
- How it was found: a random history of updating queries (`UpdateQuerySearch`, seeds 1006, 1007, 1046, 1052).
- Why tests missed it: the tests of refused definitions looked at the exception, and never committed and wrote afterwards.
- Cost: a loop over the definitions of one call; nothing per record.
- Stored bytes: unchanged.
- Regression test: `FailedIndexCreationTest`, for JSON and XML. Eight of its nine tests fail without the repair, and the ninth calls a
  method that did not exist.
- Lesson: after a refusal, go on writing ([lesson](../LESSONS.md), fragment `index-that-could-not-be-created`).
