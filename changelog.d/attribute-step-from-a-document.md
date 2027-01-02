---
section: Fixed
---
- **A step that leads nowhere selects nothing.** `$doc//@name` no longer fails on the document node, on texts, comments
  and elements without the attribute when a program uses the query library's own `CompileChain`.
  `XmlDBNode.getAttribute` returns `null` for an attribute that is not there. `sdb:path` and `sdb:select-parent` of a
  document node are empty, for XML and JSON; before, they failed, and `sdb:path` could answer with the path of
  another node (QRY-809).
