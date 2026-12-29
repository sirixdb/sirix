# Bug: the cursor of an XML resource never returned a value node

- Fix / issue: `XmlNodeReadOnlyTrxImpl.getValueNode`; found by the mutation lane of the joined 1.0
  format, before any release. The fault is on main as well.
- Symptom: `getValueNode()` threw a `ClassCastException` on every text, attribute, comment and
  processing instruction. No stored value was wrong, and `getValue()` was right.
- Trigger: any XML resource, move to a text, call `getValueNode()`.
- Root cause: the stored kinds implement `ValueNode`, their read-only wrappers `ImmutableValueNode`, and
  neither interface extends the other. A rewrite for fewer allocations took the stored node in place of
  the wrapper and cast it. `NameNode` does extend `ImmutableNameNode`, so the same step was right there.
- Why tests missed it: no test and no caller in the repository used the method.
- Regression test: `XmlNameAndValueNodeTest`; before the change it fails with the `ClassCastException`.
- Lesson: see the fragment `xml-value-node-of-the-cursor.md` in [lessons.d](../lessons.d/README.md).
