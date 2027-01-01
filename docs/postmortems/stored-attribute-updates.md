# Bug: updates of attributes of a stored document lost a value

- Fix / issue: the commit that adds this file.
- Symptom: `(delete node $e/@a, insert node attribute a {3} into $e)` left the element without the attribute, and
  `insert node (attribute c {3}, attribute c {4}) into $e` stored the second value without an error. Two attributes could
  not exchange their names. A renamed element with a new prefix was written without its namespace declaration.
- Trigger: updates of names or attributes of a stored XML document that meet in one element, or a prefix that is new.
- Root cause: the engine plans such updates on the state after the query and knows them by their classes. Sirix gave it
  each update in a wrapper, whose class it does not know. Each update met the state that the one before had left. The
  store refuses a name that is taken, and the insertion of an attribute that exists sets its value. Nothing declared the
  prefix of a new name.
- Why tests missed it: the cases of the engine ran on documents in memory only.
- Regression test: `StoredAttributeUpdateTest`, 45 of whose 66 cases failed before.
- Lesson: run the cases of a component through each wrapper around it
  ([lesson](../lessons.d/stored-attribute-updates.md)).
