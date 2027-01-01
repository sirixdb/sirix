# Bug: jn:load was the function of the engine

- Fix / issue: the commit that adds this file.
- Symptom: `jn:load('db','r','file.json')` failed with `XPTY0004: Item of invalid atomic type in typed sequence
  (expected xs:boolean)`.
- Trigger: the engine has parsed JSON, for example with `jn:parse`, before `SirixCompileChain` is used for the first time
  in a JVM.
- Root cause: the engine registers its JSON functions when their class is first used and calls the first one that takes
  the number of arguments. Sirix registered its functions before these only if nobody had used that class.
- Why tests missed it: the order of the test classes of a full run has a test of Sirix first. Half of the classes, run
  for themselves, showed it.
- Regression test: `EngineUsedFirstTest`.
- Lesson: a result must not depend on the order in which classes are loaded
  ([lesson](../lessons.d/engine-used-first.md)).
