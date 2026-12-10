---
kind: note
---
# Validate allocation instruments in their complete fork

Isolating a workload changes JIT profiles and cumulative allocation-counter calls. Attribute both
workload and counter allocations, then verify the complete affected fork before accepting a warm-up
repair. Count helper invocations separately from loop back edges, and exercise the control branches
before measurement; an OSR-compiled loop does not establish that the normal entry is compiled.
Observe completed top-tier compilation and then a quiescent warm-up round under a work cap;
scaled thresholds are not evidence of compilation. Initialize the counter's status-query path
without discarding allocation measurements.
See the [low-threshold investigation and repair](postmortems/2026-12-drained-low-threshold-allocations.md).
