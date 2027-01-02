# Bug: Mutation preflight bypassed the terminal writer check

- Fix / issue: TXN-705 clause 3, TXN-912, TXN-921.
- Symptom: A writer whose commit outcome was unknown could throw a different exception from a later mutation (including a null pointer on a released page) instead of repeating the report of the original commit.
- Trigger: After committing an insertion with an injected failed force, invoke a mutation on that writer. The JSON remove path inspected its parent before checking the transaction state.
- Root cause: Refusal validation moved before the combined access and mutation-accounting method to prevent a refused operation from rotating an epoch. This also moved mutable cursor, record and index reads before the terminal-state test. The same guard must run before preflight, while accounting and rotation belong after it.
- Why tests missed it: The refusal tests used healthy writers, while the terminal-writer conformance tests were first run against the combined branch after the joined format landed.
- Regression test: `AbstractNodeTrxImplTest.everyUseOfAWriterWhoseCommitIsUncertainRepeatsItsReport` and `UnknownCommitOutcomeConformanceTest` demonstrate the failure in the joined run at d9fd597253. The expanded case checks the original revision, timestamp, cause and refusal flag across insertions, replacements, setters, copies, moves and removal for both document models. `ChangesOfAFencedWriterTest` calls every changing method that the two interfaces have, at each kind of node, and fails when its table lacks one.
- Lesson: Preserve the ordering of admission, refusal validation and mutation accounting when changing the preflight of a writer. See [the lifecycle error precedence lesson](../LESSONS.md#check-lifecycle-error-precedence-and-identity-reuse).
