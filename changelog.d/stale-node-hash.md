---
section: Fixed
---
- **A stale node hash now identifies the failed `If-Match` precondition.** JSON and XML
  updates and deletes still return 400 without committing a revision. The message
  distinguishes a mismatched hash from a missing header.
