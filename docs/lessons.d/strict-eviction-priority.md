---
kind: note
---
## Judge an eviction rule on a workload that fills the budget

A fixed priority between caches ranks them by kind, and relief then empties the first non-empty
one whatever is in use there. Caches that share one budget need one replacement policy: each gives
in proportion to what it holds, and its own clock protects what is in use. A test that asserts the
order of a rule can only confirm the rule; add a scenario with a small cache in use beside a large
cold one and demand several times the small cache's size. Benchmarks whose data fits the budget
never call relief, so they bound only the cost without pressure: include a load or a pressure leg,
and read a load by epoch, because a median over all commits hides growth in the late large ones.
See [the strict eviction priority postmortem](postmortems/2026-12-08-strict-eviction-priority.md).
