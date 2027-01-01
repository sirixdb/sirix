# Bug: no steps from constructed elements

- Fix / issue: the commit that adds this file.
- Symptom: `<r><a/></r>/a` raised a `ClassCastException` (`ElementD2Node` to `XmlDBNode`).
- Trigger: a step on any axis but `attribute::` and `self::` from an element that the query has constructed, compiled by a
  `SirixCompileChain`. The engine alone answered.
- Root cause: the accessors of `SirixTranslator` take the place of those of the engine for every step and cast the node to
  one of the store. Only the one for attributes left other nodes to the engine.
- Why tests missed it: tests construct elements to store them, and take steps from stored documents.
- Repair: each accessor leaves a node that is not stored to the accessor of the engine.
- Regression test: `ConstructedNodeStepsTest` (25 of 25 cases failed before).
- Lesson: a repair in one of several like classes needs a test of all
  ([lesson](../lessons.d/steps-from-constructed-elements.md)).
