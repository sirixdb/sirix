---
section: Changed
---
- **Every page has a checksum in the reference that names it.** The children of index nodes, older fragments of a
  page and overflow pages had none, so one damaged byte there could give a wrong answer without a message. A read now
  fails with a corruption error (FMT-249).
