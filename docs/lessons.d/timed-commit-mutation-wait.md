---
kind: note
---
# Bound every wait for an asynchronous event

Bound each asynchronous test prerequisite independently of the suite timeout. A test waiting for an event disabled by a defect must fail promptly with the missing event named; repeated broad timeouts can exhaust a mutation lane before it reports its findings. See [the timed-commit CI postmortem](postmortems/2026-12-timed-commit-mutation-wait.md).
