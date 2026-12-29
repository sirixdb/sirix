---
kind: row
---
| A rename without hashes still serialized and hashed its old name, while budgets watched only the maintenance buffer. | Count pre-mutation hash work as well as maintenance, and remove computations whose results disabled features discard. | [XML rename hash cost](postmortems/2026-12-28-xml-rename-recovery-cost.md), `XmlHashRefreshWorkBudgetTest.aRenameWithoutHashesComputesNoHash` |
