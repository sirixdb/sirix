---
section: Fixed
---
- **The mutation job of a pull request measures `SirixVectorizedExecutor`.** PIT gave up on the class
  because of its size and reported every changed line there as not covered. The job now raises that
  limit, and it names a class PIT still cannot instrument as not measured.
