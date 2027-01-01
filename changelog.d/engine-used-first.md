---
section: Fixed
---
- **`jn:load` in a program that uses the query engine first.** If the engine had parsed JSON before the first query of
  Sirix was compiled, `jn:load` with three arguments was the function of the engine and failed with `XPTY0004`.
