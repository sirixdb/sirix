---
kind: row
---
| PIT runs all mutants of a class in one test JVM, and the check read each result as one about that mutant alone. What a test left in the process under one mutant killed or spared the next, so a mutant without an effect was killed in one run and alive in another, and no change could be sure to get green. | A result that decides an outcome needs a process of its own. Where that costs too much for all, run alone those that decide and let only the second result count; a second run that cannot finish is an error, never a pass. Say which results the cheap run can still get wrong, and measure how often. | [Deciding mutation results](postmortems/2027-01-pr-mutation-deciding-results.md), `LoneConfirmationTest`, `ConfirmationTest` |
