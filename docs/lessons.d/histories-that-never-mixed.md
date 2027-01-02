---
kind: row
---
| A test chose at random between two page forms with the first boolean of `new Random(seed)` for small seeds side by side. That boolean is the same for thousands of them, so each page had one form in all its revisions, and the run said nothing about both forms in one chain. | Do not take the first output of `java.util.Random` over seeds that follow each other; mix the seed or draw from one generator. Assert that a random setting reaches the case it stands for, and look at the counts that a run reports. | [Histories that never mixed](postmortems/histories-that-never-mixed.md), `ModelHistoryConformanceTest.aPageChangesItsFormFromRevisionToRevision` |
