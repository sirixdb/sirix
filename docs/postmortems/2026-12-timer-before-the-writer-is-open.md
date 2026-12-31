# Bug: a writer with a short commit timer cannot be opened

- Fix / issue: found by `CloseTruncateCommitInterlockTest` while the repairs for 1.0 were joined; the commit that adds this file
- Symptom: `beginNodeTrx` with a time throws `SirixThreadedException`: "ID generation is bogus because of duplicate ID.", or
  `AssertionError`: "Transaction is already closed!". No id was used twice and the caller has closed nothing.
- Trigger: the time runs out before the opening has ended. With one millisecond that happens on a busy machine in one of a hundred openings, and on
  a resource with 60 value indexes in the first one, because the opening binds a listener for each.
- Root cause: the constructor of the superclass started the timer. The timed commit replaced the storage writer while the constructor of the
  subclass still bound listeners to the old one, or it registered the new writer under the id that the session was about to register.
- Why tests missed it: tests of the timed commit use longer times and resources with few indexes, so the opening was always faster.
- Repair: the session starts the timer once it has registered the writer. A time below one millisecond is refused as before, now by the constructor's own check,
  because the refusal of the scheduler would come too late.
- Regression test: `TimedWriterOpeningTest`: 25 openings with a timer of one millisecond on a resource with 60 indexes; it fails before at the first one.
- Lesson: [An object must not start a thread on itself while it is made](../lessons.d/timer-before-the-writer-is-open.md)
