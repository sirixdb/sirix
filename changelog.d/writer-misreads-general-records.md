---
section: Fixed
---
- **A write transaction reads strings of about 1,000 bytes correctly.** It could see a wrong parent,
  wrong siblings and a wrong value for them on a page it had already changed, and a removal or a move
  from there stored wrong links. Read-only transactions were not affected.
