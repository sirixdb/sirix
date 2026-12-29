# Startup admission needs evidence in both JVMs

Fresh-JVM option tests load original bytecode, so they cannot detect removal of a check in PIT's
JVM. Pair them with in-process public entry-point refusal tests, retaining the subprocess checks
as the oracle for the actual environment diagnostic. Cover sibling entry points together.
