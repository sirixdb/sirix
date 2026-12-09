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
- **A large processing instruction reads back correctly on a hashed resource.** The reader of a
  processing instruction's record image consumed an 8-byte node hash that the writer of that image
  never wrote, before the descendant count the writer did write, which left it 8 bytes ahead. On a
  resource with `hashKind` ROLLING, a processing instruction stored generically in a page — from a
  content of 960 bytes on, which the node factory cannot write within the per-record size cap, and
  up to the length at which the record moves to an overflow page and is read through the record
  persister — therefore read its compressed flag, its content length and its content from the wrong
  offsets, and the first read of its value threw `NegativeArraySizeException`. A processing
  instruction is a leaf: its image now carries neither field
  ([FMT-501](spec/FMT-disk-format.md#fmt-501--descendant-count-field-of-container-records)).
