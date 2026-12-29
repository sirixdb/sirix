# Bug: an import counted a field twice and replaced every object that changed

- Fix / issue: the commit that adds this file; requirement
  [JAPI-308](../../spec/JAPI-java-api.md#japi-308--a-new-version-keeps-the-identity-of-its-fields).
- Symptom: `jn:import` of a list of orders in which one price changed answered with a `replace` of the
  whole order. The order and all its fields got new node keys, so their history ended there. The new
  document itself was stored correctly.
- Trigger: `[{"id":1,"price":100,"status":"paid","n":4}]`, then the same with another price. One changed
  field was enough, whatever the number of fields.
- Root cause: the import matches an object with an old one if at least half of its descendants are
  matched. `JsonFMSEVisitor.countDescendants` counts them and adds one for each child that is an inner
  node. Named primitives once were two records, a key and a value. Since they are one record,
  `NodeKind.playsObjectKeyRole` holds for it, and the visitor counted it once as a leaf and once as an
  inner node. The number of matched descendants counted it once. An unchanged object of plain fields so
  reached exactly one half, and any change took it below.
- Why tests missed it: the tests compared the stored document with the new one, which is right for every
  matching, also for one that matches nothing. Identity was asserted only for subtrees without a change.
  A stranger's first list of orders showed it.
- Regression test: `JsonNewVersionTest#aChangedFieldOfAnObjectInAnArrayIsOneUpdate` and
  `#fieldsDoNotWanderBetweenTheObjectsOfAnArray`; `JsonNewVersionPropertyTest` checks for random series of
  documents that every kept object keeps its members. All fail without the fix.
  `./gradlew :sirix-core:test --tests '*JsonNewVersion*'`
- Lesson: when two records become one, look at every place that asks for the role of a kind and adds to a
  count. Test a difference by what it says, not only by what it leads to
  ([lessons](../LESSONS.md)).
