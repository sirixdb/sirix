# Bug: A test that read what earlier pages had left in memory

- Fix / issue: the commit that adds this file; a fault of a test, no product code is concerned.
- Symptom: `RowLeafConformanceTest.aMethodThatReadsThePageAnswersAsOnTheSlottedForm` failed now and then under mutation testing, for the method
  `isFusedObjectNamedNumberDecimalSlot`. In one run it claimed 21 mutants of other classes. One of them adds 0 with the other sign,
  which no test can find. Mutants that it claimed by chance were counted as found, so survivors could hide behind it.
- Trigger: a process that has used and released pages before. In a process of its own the test passed 25 times out of 25.
- Root cause: the method answers for slots with a named number only, and its comment says that the caller must check this. The test asked
  about slots of every kind. The method then takes a byte of another record for an offset, and reads up to 255 bytes further on. Of 2,302 such reads,
  672 ended behind the record and 72 behind all records of the page, in memory that the page before it had filled. Every caller in the product
  checks the kind first.
- Why tests missed it: the test has a list of methods that answer for certain kinds only. Three sister methods were on it, and this one and
  `isFusedObjectNamedStringValueCompressed` were not. Unused memory is mostly 0, and then both page forms give the same wrong answer.
- Regression test: the test itself now leaves small values in the memory before it opens each page. Without the two entries in the
  list it fails each time, at the same slot.
- Lesson: [test-read-behind-the-record](../LESSONS.md) (fragment `docs/lessons.d/test-read-behind-the-record.md`).
