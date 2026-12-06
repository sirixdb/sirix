---
section: Fixed
---
- **A resource replaced through REST stores its node hashes and descendant counts.** A JSON
  resource replaced through `PUT /{database}/{resource}` was committed with a count of 0 and, with
  `hashType=ROLLING`, a stored hash of 0 on every container, because bulk insertion
  switched on by the importer maintained both only in a transaction with an auto-commit threshold.
  It now maintains them per insert in every transaction (TXN-901).
- **Every revision of an auto-committing XML subtree import holds exact hashes and counts.**
  `insertSubtreeAs*` on an XML resource computed both in one pass at the end, so a revision that an
  automatic commit published during the import held zeros. An auto-committing transaction now
  maintains them per insert, as the JSON import does (TXN-901).
- **An XML subtree move survives an automatic commit inside it.** `moveSubtreeToFirstChild` and
  `moveSubtreeToRightSibling` read the moved record before the check that may commit. When the
  auto-commit threshold was reached by the move itself, the move failed or stored wrong counts.
  The records are now read after that check.
- **A hashed XML import counts the records before its root element.** `insertSubtreeAsFirstChild`
  of an XML text that starts with a comment or a processing instruction, on a resource with
  `ROLLING` hashes and outside an auto-committing transaction, left those records out of every
  ancestor's descendant count and hash. They are now added like the root element's subtree
  (TXN-901).
- **A failed XML subtree import leaves the writer refusing commits until a rollback.** When
  `insertSubtreeAs*` on an XML resource failed part-way, bulk-insertion mode had already switched
  per-insert maintenance off and the pass that makes up for it never ran, so the records already
  written stayed committable with every ancestor's count too small, and the mode stayed on for the
  rest of the transaction. The import now marks the transaction rollback-only and restores the
  mode, as a failed JSON import already does (TXN-308).
