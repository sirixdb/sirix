---
kind: row
---
| A refused XML move or rename counted itself and could trigger an automatic commit. The rule was written for both writers, but only JSON had the check at the right place and only JSON had the test. | A rule for the JSON and the XML writer needs its cases for both. A test table with a case for one of them only is an open point. | [Refused XML move](postmortems/xml-refused-move-count.md), `RefusedMutationTest` |
