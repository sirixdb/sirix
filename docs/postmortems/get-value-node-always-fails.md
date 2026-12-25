# Bug: `getValueNode()` failed on every node

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680);
  [JAPI-114](../../spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position), clause 2.
- Symptom: `XmlNodeReadOnlyTrx.getValueNode()` threw a `ClassCastException` on a text, a comment, a
  processing instruction and an attribute, which are all nodes it is for.
- Trigger: any call on a node with a value.
- Root cause: The method cast the node itself to `ImmutableValueNode`. The nodes implement `ValueNode`,
  which is another interface; only their immutable views, which `getNode()` returns, implement the type
  the method promises. The cast compiles because both are interfaces.
- Fix: the method returns the view that `getNode()` creates.
- Why tests missed it: Nothing called the method. The mutation lane reported the changed line below it
  as not covered.
- Regression test: `CursorDeweyIdTest.aTakenNameNodeOrValueNodeStaysAsItWas`. Before the fix:
  `TextNode cannot be cast to class ImmutableValueNode`.
- Lesson: see [LESSONS.md](../LESSONS.md).
