---
section: Fixed
---
- **The pull-request mutation lane analyses classes with very long methods.** PIT's copy of ASM stops
  computing stack map frames after 100 million steps, which one grouping method of
  `SirixVectorizedExecutor` exceeds. Every pull request that changed this class got an incomplete
  analysis
  ([CONV-205](spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope)).
