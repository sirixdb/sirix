---
section: Fixed
---
- **A refused store stays unchanged after an interrupted commit.** A writer that recovers from an interrupted
  commit reads the newest committed revision before it cuts off what the interrupted commit left. A store
  that this version cannot read is refused without a change.
