---
kind: note
---
# Validate allocation instruments in their complete fork

Isolating a workload changes JIT profiles and cumulative allocation-counter calls. Attribute both
workload and counter allocations, then verify the complete affected fork before accepting a warm-up
repair. An isolated pass does not resolve a failure elsewhere in that fork.
See the [unresolved low-threshold investigation](postmortems/2026-12-drained-low-threshold-allocations.md).
