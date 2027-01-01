---
kind: row
---
| A new check at the end of an import refused every document with `xmlns=""` on an element without a namespace: `null` and `""` were taken for two namespaces. | A new refusal needs as many examples that must pass as examples that must fail. Before the commit, run every test that goes through the changed operation, whatever lane it is in. | [empty default namespace](postmortems/2027-01-empty-default-namespace-refused.md), `XmlNamesOfAnImportTest.anImportTakesEveryNameOfADocument` |
