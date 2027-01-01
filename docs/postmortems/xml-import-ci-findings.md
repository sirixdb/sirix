# CI: the staged document of an import, and a default position in xn:diff

- Fix / issue: PR #1744; CI run 53072736264.
- Symptom: the verdict was red for two findings of SonarCloud (java:S2095) and one undetected mutant.
- Trigger: S2095 at the private staging database of the XML and of the JSON import; the mutant removes
  `oldPositions.defaultReturnValue(-1)` in `XmlDiffScript.replaceRootElement`.
- Root cause: both imports gave the staged document up by hand in a `finally`, because closing it could
  throw and so hide a revision that is stored (JAPI-310 rule 6, TXN-307). Every user of the staging
  database had to know that. The mutant changes nothing that can be seen: a node that the old revision
  does not hold beside its root element is always reported as inserted or as a replacement, and both are
  refused before its position counts.
- Resolution: `PrivateStagingDatabase.close` keeps the rule itself. It logs a removal that fails and throws
  nothing, so both imports use try-with-resources. The mutant has a disposition with that argument.
- Why tests missed it: no test made the removal fail after the commit, and none asked for the writer of the
  target while it was taken and the staged document was open.
- Regression test: `ImportStagingRemovalTest` (`:sirix-core:test`), for XML and JSON. With a `close` that
  throws, its cases for a stored revision fail.
- Lesson: a rule about closing belongs to the class that is closed, not to each of its users. See
  [LESSONS](../LESSONS.md).
