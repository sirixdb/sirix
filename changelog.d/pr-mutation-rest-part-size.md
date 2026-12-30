---
section: Fixed
---
- **The mutation analysis of a larger REST change finishes in its time.** One part judges at most 200 changed lines of `sirix-rest-api` instead of 400, because every test of that module sends HTTP requests. The tests, the mutants and the time of a part are unchanged ([CONV-207](spec/CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs)).
