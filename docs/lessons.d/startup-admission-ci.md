---
kind: note
---
# Startup admission needs evidence in both JVMs

Fresh-JVM option tests load original bytecode, so they cannot detect removal of a check in PIT's
JVM. Pair them with in-process public entry-point refusal tests, retaining the subprocess checks
as the oracle for the actual environment diagnostic. Cover sibling entry points together.

Exercise admission with shared state already initialized. For fractional sibling IDs, test strict
ordering against both bounds when the right bound has a refinement division.
