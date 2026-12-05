---
kind: note
---
When retiring a public option, update cross-repository CI test contracts as well as local tests:
change the other repository's tests there and pin this repository's CI to that commit, so neither
side has to merge first. Never rewrite another repository's tests from this one.
PIT must receive execution-time test properties explicitly, and spec-derived tests need lane
associations when their names differ from the implementation. Check authorized success as well as
refusal on every new overload, test optional metadata members independently, and discard obsolete
bytecode dispositions after method edits.
Every REST test runner needs an owned temporary directory: global staging/temp snapshots
must not count Docker's or another JVM's files as writes by the request under test. Configure
the namespace at the shared Gradle test boundary and reuse its directory in mutation runs;
isolating only mutation workers leaves the ordinary CI lane flaky. Inspect the effective JVM
arguments: Gradle omits some JVM properties from the `systemProperties` map.
Validate both changelog and lesson fragments with the repository's fragment check before delivery;
plain prose without the required destination front matter blocks CI and release collection.
