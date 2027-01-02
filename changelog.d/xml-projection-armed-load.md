---
section: Fixed
---
- **An edit in the transaction of an XML load that builds a projection index no longer fails the commit.**
  When it reaches a row that is already built, the index becomes unavailable (TXN-916).
