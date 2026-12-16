# Bug: rolling-hash CI evidence became stale and REST tests were unmapped

- Fix / issue: PR #1584; CONV-204 and CONV-307.
- Symptom: the evidence job rejected all five regression proofs; the REST mutation job
  reported `unmapped` without running PIT.
- Trigger: removing the obsolete postorder traversal changed executable core sources and
  two Kotlin comments after the proofs had been recorded.
- Root cause: proof freshness is relative to executable inputs, so earlier successful runs
  did not attest the final code. The Kotlin source also lacked a test association: its
  behavior suite is named `JsonStreamingShredderTest`, without the implementation's Kotlin prefix.
- Why tests missed it: the behavior suites passed, but that does not establish evidence
  freshness or guarantee the mutation selector will discover a differently named suite.
- Regression verification: run the real `pr_mutation.py select` and REST `run --blocking`
  consumers with the association, then regenerate all five proofs using `fail_before.py`
  and check them using `evidence_manifest.py check`. The CI artifact before this fix
  reports no selected REST tests; the stale manifest check rejects all five old records.
  These checks exercise the declarative association and evidence contracts directly.
- Lesson: [fragment](../lessons.d/rolling-hash-ci-evidence.md), for collection into
  [LESSONS.md](../LESSONS.md): record proofs after executable changes and rebases, and
  inspect the mutation selector's resolved tests even for comment-only Kotlin changes.
