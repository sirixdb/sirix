---
section: Fixed
---
- **Members inserted beside a member.** `insertSubtreeAsLeftSibling` and `insertSubtreeAsRightSibling` with
  `SkipRootToken.YES` stored `{"b":{"a":7}}` beside a member as `"b":{},"a":7`, without an error, and could turn the order of
  the members round; a load from a `JsonReader` refused two plain members. Every member now stands beside the node of the call, in the
  order of the text ([TXN-923](spec/TXN-transactions-durability.md#txn-923--where-the-members-of-a-fragment-without-its-root-stand)).
