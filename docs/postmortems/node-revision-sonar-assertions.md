# Bug: snapshot identity assertions fail the Sonar reliability gate

- Fix / issue: PR #1595; Sonar analysis of `b72f47f905024ee70d803fe05a395bb6af441722`.
- Symptom: both Sonar checks fail the new reliability rating (D); the other gate conditions pass.
- Trigger: analyze `LeafRevisionRepresentationTest` with rule `java:S5845` enabled.
- Root cause: the fixture holds a record through `FlyweightNode`, but compares it to a `Node`
  and a plain `Object` using generic inequality assertions. The concrete records implement both
  interfaces and the runtime checks pass, but these operand types trigger dissimilar-type findings.
- Correction: compare distinct node identities through `Node`; express rejection of an unrelated
  object and null as boolean assertions on `equals`. This preserves all three negative checks
  without changing production equality or suppressing the analyzer rule.
- Why tests missed it: runtime JUnit success does not validate the static assertion-type rule.
- Regression test: the existing `LeafRevisionRepresentationTest` checks equal snapshots, distinct
  keys, unrelated objects and null for Boolean, Null and Namespace records, each with and without
  Dewey IDs. Its identity oracle is the supplied node key and the Java equality contract; a node
  that accepts a different key or unrelated object must fail. Run
  `./gradlew :sirix-core:test --tests io.sirix.node.LeafRevisionRepresentationTest`.
  The original failure evidence is hosted run 49928281239; confirmation that S5845 is cleared
  requires the next hosted Sonar analysis.
- Lesson: [assertion operand types](../lessons.d/node-revision-sonar-assertions.md).
