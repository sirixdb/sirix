---
kind: row
---
| The automatic commit recognised the writers it had already committed by the number of the transaction. The number is unique within one resource, so the writer of a second resource was skipped. | An identifier is unique only within the scope that hands it out: compare the object, or the identifier together with its scope. Test operations over several resources with resources that are equal in every count. | [Write-up](postmortems/2027-01-lost-update.md), `AutomaticCommitTest` |
