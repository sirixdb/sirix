---
section: Fixed
---
- **A failed `xn:import` no longer locks the resource (JAPI-310).** If the commit of an XML import failed,
  for example on a full disk, its write transaction stayed open and every later import or update was
  refused until a restart. The transaction is now ended; nothing of the failed import is committed.
