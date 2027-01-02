# Bug: a cold query loaded every shape in front of the one it needed

- Fix / issue: commits `f984abcfe`, `f04f04b56`, `9e86494d4` and the one after it, on the branch of the row form before its merge; never on `main`.
- Symptom: the first page of rows that is opened after a start brought 0.27 MB (JSONBench) to 0.35 MB (ClickBench) of shapes into memory for one or
  two shapes. Every cold query that an index answers allocated 1.02 to 1.64 times what it does on `main`, and 27 of the 43 cold queries of ClickBench took more instructions. The simplest
  one, a count, took 18.5 million instead of 16.0, also after 150 runs. No answer was wrong.
- Trigger: a page that names a shape with a high number, with caches empty. Threads that import side by side number shapes as they come to them, so the first page of a store often names a late one.
- Root cause: a shape does not say how long it is, so a segment of the table can only be gone through from its start. The loader took every shape
  that it passed into its store, and it decoded and checked every field of them, though only the end of each was needed. FMT-267 said that a cold read spends
  what the pages name, and in the next sentence allowed all numbers up to the largest one.
- Why tests missed it: the allocation test for a page asked for the *first* shapes of a table of a thousand, where nothing stands in front. The counts of
  cold queries were made on stores without a projection index: each query read thousands of document pages there, and 0.35 MB beside 50 MB are nothing. On stores as
  the loaders of the benchmarks make them a cold query takes about 1 MB.
- Regression test: `ShapeLoadingConformanceTest.onlyTheShapesThatAreAskedForAreTaken`, `thePageGetsRoomForItsShapesWhereverTheyStand` and `aWrongFieldConcernsOnlyThoseWhoAskForItsShape`
  fail with the loader before. `./gradlew :sirix-core:test --tests "*ShapeLoadingConformanceTest"`
- Lesson: ask for the last element too when a cost is said to depend on what is asked for, and count a workload in the store that its own loader makes
  ([lesson](../lessons.d/shapes-in-front-of-the-one-asked-for.md)).
