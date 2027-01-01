---
section: Fixed
---
- **A load that fails cannot be committed in part.** `XmlShredder`, `XMLUpdateShredder`, `JsonShredder`,
  `JacksonJsonShredder`, `JsonItemShredder`, `JsonResourceCopy`, the JSON difference import, a handler derived from
  `AbstractShredder`, the calls of `XmlDBNode` that take a parser, `copySubtreeAs...` of both formats and the JSON
  loader of the REST server leave the transaction rollback-only when they fail after the first node. Before, a caller
  that caught the exception could commit `<s>` of `<s><t/>`. A load that changed nothing leaves the transaction
  usable. To keep changes made before a load, commit them before it (TXN-315).
