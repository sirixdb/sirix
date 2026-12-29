# Bug: a long number loaded as a string

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: `jn:store('d','r','[10...0]')` with a number of 66 digits, or any number of 1,024 chars and more, stored a
  string. `[NaN]` stored the string `NaN`, `[01]` the string `01`.
- Trigger: a load through `JsonShredder#createStringReader`, `JsonShredder#createFileReader` or a partition of
  `JsonPartitioner`.
- Root cause: these readers were lenient. Gson reads a literal it does not know as an unquoted string then. It does not
  know a number that is longer than its buffer, and one whose digits make its 64-bit counter zero, such as a 1 with 65
  zeros. The caller sees the token of a string.
- Why tests missed it: the longest number in a test had 40 digits. `jn:load` of a URI reads without leniency.
- Regression test: `JsonInputExactnessTest`.
- Lesson: see [the lesson](../LESSONS.md). A lenient parser guesses; a store must not.
