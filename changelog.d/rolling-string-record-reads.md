---
section: Fixed
---
- **String array values read back correctly on resources with hashing enabled.** Some values
  stored in raw record form could previously read back corrupted or fail to read after a commit
  or reopen.
