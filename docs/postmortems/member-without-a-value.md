# Bug: an inserted member without a value ended in a NullPointerException

- Fix / issue: the commit that adds this file.
- Symptom: `insert json {"z":()} into $d` and `replace json value of $d.a with {"z":()}` failed with a
  `NullPointerException`, although `{"z":()}` prints as `{"z":null}`.
- Trigger: a constructed object with a member whose value is the empty sequence, at any depth of the new content.
- Root cause: the engine gives the value of such a member as a Java `null`. The serializer prints it as null, the two
  places that store an object took it for a value.
- Why tests missed it: new content was always written with values.
- Regression test: `JsonUpdatesTest.aMemberWithoutAValueIsNull`.
- Lesson: what an object prints and what is stored of it are compared ([lesson](../lessons.d/member-without-a-value.md)).
