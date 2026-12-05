---
kind: note
---
- In byte-output allocation budgets, include strings that require escaping. A fast path for
  unescaped strings does not prevent a temporary decoded and escaped String per value on
  the other branch. Reuse the byte sink to emit escaped runs and compare the spelling to
  the original serializer, not to the conservative escape prescan.
  ([Postmortem](postmortems/2026-12-diff-read-escaped-allocation.md))
