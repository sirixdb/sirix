# Bug: a writer whose commit is in doubt failed of its own checks instead of reporting the commit

- Fix / issue: [TXN-705](../../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)
  clause 3; found by the full test suite after the refusals of [refused-mutation-admission](refused-mutation-admission.md)
  met the fence of uncertain commits (pull request 1709) in one branch.
- Symptom: `JsonNodeTrx.remove()` of a writer whose commit had an unknown outcome threw a `NullPointerException`.
  The other changing calls that look at the parent, a sibling or another node first did the same, and a call at a
  position it does not fit threw its `SirixUsageException`. The caller did not learn that its commit is in doubt. Nothing
  was written and no stored byte was wrong.
- Trigger: a commit whose force fails, then any change through the same transaction. Insertions beside a node, copies, moves
  and `remove` failed for every position of the cursor.
- Root cause: the check whether the writer may still write was part of the accounting of a change
  (`checkAccessAndCommit`). TXN-921 needs every refusal before that accounting, so the checks of a position moved in
  front of it, and with them in front of the check of the writer. They read records, and a writer that ended by a
  failed commit has no pages any more.
- Why tests missed it: each branch was correct alone. The tests of the fence use one change, `remove`, and the tests of the
  refusals use writers that can write.
- Regression test: `ChangesOfAFencedWriterTest` calls every changing method of `JsonNodeTrx` and `XmlNodeTrx` at each kind of
  node after a failed commit, and compares its list with the interfaces. Before the fix nine of its ten tests
  fail, afterwards none.
- Lesson: a call asks whether its transaction can go on before it reads anything, and it does so apart from the accounting.
  See [LESSONS](../LESSONS.md) (fragment `fenced-writer-checks-first`).
