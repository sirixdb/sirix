---
section: Fixed
---
- **The mutation check of a pull request gives the same answer twice.** PIT runs all mutants of a class in
  one test JVM, so what a test left there under one mutant could decide the next. A survivor without an
  entry, and a killed mutant with an `equivalent` entry, now runs once more alone in a fresh JVM, and only
  that result counts; without one the part is in error. A part whose downloads a repository refuses with
  429 or 5xx tries again for up to 10 minutes of pauses instead of failing at once
  ([CONV-208](spec/CONV-conventions.md#conv-208--a-mutation-result-that-decides-is-confirmed-alone),
  [CONV-209](spec/CONV-conventions.md#conv-209--a-refused-download-is-repeated-before-the-analysis-fails),
  [write-up](docs/postmortems/2027-01-pr-mutation-deciding-results.md)).
