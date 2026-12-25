# Bug: the native CLI ships its builder's paths

- Fix / issue: [#1612](https://github.com/sirixdb/sirix/issues/1612)
- Symptom: `sirix-cli` contained the absolute paths of the jars it was built from, with the builder's
  user name and checkout directory. Anyone who downloads a release binary can read them.
- Trigger: any `:sirix-kotlin-cli:nativeCompile`; `strings sirix-cli | grep logback.xml` lists
  `file:<checkout>/bundles/sirix-query/build/libs/sirix-query-….jar!/logback.xml` and three
  status messages with the same and the `sirix-core` jar.
- Root cause: `--initialize-at-build-time=ch.qos.logback` ran logback's set-up inside the image
  builder. A configured context remembers the URL of its configuration and its status messages, and the
  image heap snapshot copied both into the executable.
- Why tests missed it: every native test ran the executable; none looked at its bytes.
- Regression test: `python3 tests/native/check_executable.py <sirix-cli>`
  ([NATIVE-508](../../spec/NATIVE-embedded-c-api.md#native-508--shipped-executables-contain-no-build-host-path)).
  It fails on an image of `f74cd3c2f` with the strings above and passes after the fix. Its logging half
  passes on both, which is the evidence that log output did not change.
- Lesson: [build-time initialization snapshots the builder](../LESSONS.md).

## Second effect of the fix

Two jars on the CLI's class path hold a `logback.xml`. Logback warns about the second one and prints that
warning with all its other set-up notes on standard output. During an image build this went to the build
log; at run time it would precede every command result. `silenceEmbeddedLoggingSetup` therefore installs
logback's silent status listener in the native executable, unless the user names a configuration or a
listener. The CLI on the JVM has always printed these notes and is not changed here.

## Not fixed here

`sirix-rest-api` had the same defect and one more
([its write-up](2026-12-25-native-server-build-host-paths.md), #1613). The `sirix-query` image still
initializes logback at build time. That image is `sirix-bench` by default and `sirix-shell` when built as
[README.md](../../README.md) describes, so the second shipped CLI has the same defect and no check.
