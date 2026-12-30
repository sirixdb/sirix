---
kind: row
---
| A test asked page methods about slots of kinds for which they say nothing. The answer came from memory that an earlier page had used, so the test failed by chance, and mutation testing counted those failures as mutants found. | Fill recycled memory with other values before a test reads a page. When a mutant that is proved equivalent is reported as found, a test fails by chance: repair it and repeat every run that it took part in. | [Read behind the record](postmortems/test-read-behind-the-record.md), `RowLeafConformanceTest.aMethodThatReadsThePageAnswersAsOnTheSlottedForm` |
