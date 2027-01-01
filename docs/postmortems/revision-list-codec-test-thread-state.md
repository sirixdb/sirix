# Bug: a test of the list encoder depended on what its thread had encoded before

- Fix / issue: `RevisionListCodecTest`; found while reading a mutation report, before any release.
- Symptom: `theBufferGrowsForALongerListOnly` failed whenever its thread had encoded a longer list
  before. In the mutation lane it detected 261 of the 332 mutants of `RevisionListCodec`, among them
  three that cannot change any result.
- Trigger: run the class twice in one JVM on one thread. The second run fails.
- Root cause: the encoder keeps its buffer for the life of a thread. The test took the calling
  thread's encoder and expected its first, small buffer. The lane reuses one JVM for many mutants, so
  from the second mutant on the test failed for every one of them, whatever it changed.
- Why tests missed it: every other run executed the test once per JVM, with no longer list before it.
  A mutant that is reported as detected is not looked at again.
- Regression test: the test encodes on a thread of its own. Launched twice in one JVM, the old version
  passes once and then fails with "expected: not same"; the new one passes both times.
- Lesson: see the fragment `revision-list-codec-test-thread-state.md` in
  [lessons.d](../lessons.d/README.md).
