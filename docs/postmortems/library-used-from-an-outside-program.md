# Bug: a program outside the build needs what the build knows

- Fix / issue: requirements [JAPI-114](../../spec/JAPI-java-api.md#japi-114--one-jvm-option) to
  [JAPI-117](../../spec/JAPI-java-api.md#japi-117--one-dependency-is-enough-to-compile); measured in
  [FIRST_HOUR.md](../FIRST_HOUR.md).
- Symptom: a new Maven project with `sirix-query` as its only dependency met four errors in a row.
  1. The compiler did not find `io.sirix.access.Databases`.
  2. Without JVM options the program created a database directory and then ended with
     `NoClassDefFoundError: jdk/incubator/vector/Vector` inside a page class.
  3. The guide asked for twelve options, ten of which nothing needs.
  4. About twenty lines of Logback's start-up report stood in front of the program's own output.

  A build of `main` could not be tried in another project at all: `publishToMavenLocal` stopped
  without a GPG key.
- Trigger: any program that is not started by this repository's Gradle build.
- Root cause: every option, dependency and logging file was present wherever the project's own tests
  ran, so nothing showed what a program has to bring itself.
  1. `sirix-query` declared `sirix-core` as `implementation`, although its public methods take and
     return `sirix-core` types. The published POM therefore had it in scope `runtime`.
  2. The vector module is first needed when a page class is loaded. No earlier call asked for it.
  3. The options were added over the years for code and dependencies that are gone. A superfluous
     option causes no error, so none was removed.
  4. `sirix-core` and `sirix-query` both shipped a `logback.xml`, and the first one had an appender
     that nothing referred to. Each is a warning, and one warning makes Logback print its whole
     report to standard output.
  5. Signing was required for every publication, not only for those to Maven Central.
- Why tests missed it: no test started a JVM with fewer options than the build, looked at the class
  files, or compiled a program against the published metadata. The release smoke test passed all
  options and silenced Logback.
- Regression test: `MissingJvmOptionTest`, `RuntimeRequirementsTest`, `FewestOptionsTest`,
  `PublishedClassesTest`, `RestMissingJvmOptionTest`, `McpMissingJvmOptionTest` and `tests/examples/first-program.sh`. Before the
  fix, `MissingJvmOptionTest` failed with `created=true` where a refusal was expected,
  `FewestOptionsTest` on the lines Logback had printed, `PublishedClassesTest` on two configuration
  files, and `RestMissingJvmOptionTest` because the server kept running. The build no longer passes
  the ten options, so the compiler refuses an internal package or a preview feature in main code.
- Lesson: test a library from a program that has only what a user has; see
  [LESSONS.md](../LESSONS.md).
