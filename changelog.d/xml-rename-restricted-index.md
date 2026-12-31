---
section: Fixed
---
- **Path-restricted XML indexes follow exclusive renames.** PATH and CAS postings enter and leave
  restricted definitions when a renamed ancestor changes which path expressions match, even when
  the path class keys are retained ([TXN-913](spec/TXN-transactions-durability.md#txn-913--restricted-index-membership-follows-a-retained-path-class)).
