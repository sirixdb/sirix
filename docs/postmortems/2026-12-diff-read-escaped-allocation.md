# Bug: Escaped diff strings allocate temporary string copies

- Fix / issue: [REST-309](../../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read).
- Symptom: the diff-specific writer allocated 4,770,864 bytes for 16,384 mixed UTF-8
  string emissions after warm-up, even with a non-allocating output sink.
- Trigger: include embedded quotes, slash, control characters or Unicode escape ranges
  in the values emitted by a diff read.
- Root cause: the escaped-value branch converted the UTF-8 bytes into a String before
  calling the ordinary escaping helper, which can allocate another buffer and String.
  The byte sink could already copy unescaped runs without allocating, but that path was
  not used in this branch.
- Why tests missed it: the original allocation regression added a collapsed array; it did
  not emit a string requiring escapes. The ordinary JSON escaping helper's lexical behavior
  includes leaving DEL (U+007F) literal, unlike the conservative byte prescan's escape flag.
- Regression tests: `DiffReadWireTest` compares the wire spelling against the ordinary
  escaping helper; `DiffReadWireAllocationBudgetTest` measures thread allocation with a positive control.
  The allocation assertion failed before the direct UTF-8 escape implementation and passed
  afterward. An intermediate implementation incorrectly escaped DEL; the lexical assertion
  caught it. The final implementation also matched an exploratory comparison covering
  all 1,112,064 Unicode scalar values and 10,000 seeded flagged random byte sequences.
- Lesson: test escape-required values alongside unescaped ones in byte-output allocation
  budgets. A prescan can conservatively flag a byte without requiring an escape: compare
  against the original wire spelling instead of treating the prescan as the lexical oracle.
