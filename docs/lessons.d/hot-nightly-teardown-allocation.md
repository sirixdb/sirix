---
kind: row
---
| A JMH trial teardown added disposal allocations to a lookup series although the benchmark method did not change. | Inspect raw per-iteration allocation and the profiler's actual lifetime; let the recorder dispose of its private fixture outside the measured process. | [HOT nightly teardown allocation](postmortems/2026-12-hot-nightly-teardown-allocation.md), HotFixtureLifetimeTest |
