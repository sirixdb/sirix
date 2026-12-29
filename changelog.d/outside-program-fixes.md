---
section: Fixed
---
- **`io.sirix:sirix-query` alone is enough to compile a program.** Its POM listed `sirix-core` in
  scope `runtime`, although its public methods use `sirix-core` types.
- **The libraries no longer print Logback's start-up report to standard output.** Two jars shipped a
  `logback.xml`, and one of them had an unused file appender. `sirix-core` now ships the only one.
- **`./gradlew publishToMavenLocal` works without a GPG key.** Only a publication to a remote
  repository is signed, or a local one with `-PsignLocalPublication=true`
  ([write-up](docs/postmortems/library-used-from-an-outside-program.md)).
