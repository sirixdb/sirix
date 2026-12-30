---
kind: note
---
Mutation baselines must exclude unseeded exploration while retaining its full ordinary test workload.
For byte-bounded caches, derive tests from exact capacity, repeated eviction, scoped retirement and
in-flight ownership; value round trips alone do not prove a materialization or retention bound.
Retire retained carriers at transitions that replace an overflow representation or retire its owner;
inline-only field rewrites need no account-retirement hook. Run spill-versus-plain equivalence with the
same deterministic codec policy in PIT as in its dedicated fork.
Check lesson metadata and links against the collected destination, and run the formatter after the
final edits alongside the runtime checks.
See [the postmortem](postmortems/2026-12-30-overflow-mutation-lane.md).
