---
kind: note
---
# Exercise vector-width boundaries in allocation budgets

A no-top-tier path cannot rely on Vector API operations being allocation-free.
Use values longer than the widest supported vector species in output allocation
budgets, including ASCII, multibyte and escaped values; verify narrow-vector
execution as well. A short fixture that stays scalar on x86 can allocate on ARM.
See the [CI allocation postmortem](postmortems/2026-12-diff-read-ci-vector-allocation.md).
