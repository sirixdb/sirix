---
section: Fixed
---
- **A failed parallel import and a repeated commit return their memory.** A parallel JSON import that was refused, and a
  commit that was called again after it had failed while it wrote, each kept page frames until the process ended
  (TXN-709, TXN-305).
