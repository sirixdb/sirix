# Bug: prefix-only XML renames disappeared from diffs

- Fix / issue: R9; QRY-901.
- Symptom: renaming `p:r` to `q:r` with the same URI and local name stored the new prefix,
  but `xn:diff` returned no script. Attribute renames behaved identically; namespace renames
  were reported as SAME by the full diff's namespace-event loop.
- Trigger: commit `<p:r xmlns:p="urn:x" xmlns:q="urn:x"/>`, change only the element prefix,
  and diff the two revisions. An unused namespace binding isolates the namespace case.
- Root cause: two diff boundaries used expanded-name equality, which deliberately ignores prefixes,
  although the stored-document diff contract includes them. The full diff's existing name helper
  already compares prefix keys, but its namespace reporting loop bypassed that helper.
- Why tests missed it: renames changed local names or URIs as well; those differ under expanded-name
  equality. Storage prefix-rename tests did not check the consumers of the resulting revisions.
- Regression test: `XmlDiffScriptTest.prefixOnlyRenamesReplayTheLiteralDocument` checks elements,
  attributes and namespaces with and without a rename, across hash modes and in both directions.
  The script runs against the old revision and its result is compared with independently supplied
  literal XML for the renamed revision, including prefixes, rather than with the script's own
  output rule. Replay is compared with that revision by the QRY-901 node-and-scope oracle, which
  treats an explicit empty default-namespace undeclaration as equivalent to no default namespace.
  `XmlNamespacePrefixDiffTest` checks full-diff events after reopening, both directions, and
  unchanged revisions. Focused command: `:sirix-core:test --tests '*XmlNamespacePrefixDiffTest'
  :sirix-query:test --tests '*XmlDiffScriptTest'`.
- Lesson: [compare names using the consumer's contract](../lessons.d/xml-prefix-diff.md).
