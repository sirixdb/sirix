# Bug: Build-time logging initialization records the builder's paths in a native image

- Fix / issue: libsirix shared build ([#1438](https://github.com/sirixdb/sirix/issues/1438)),
  [NATIVE-502 and NATIVE-505](../../spec/NATIVE-embedded-c-api.md#25-shared-library-build-artifact).
  Found by the first run of the host-path check, before the library target was committed. The
  existing native executables are not changed here; see *Symptom*.
- Symptom: A shared image built by the I2 smoke recipe from the core/query classpath contains
  `Resource [logback.xml] occurs at [jar:file:<repository>/bundles/sirix-core/build/libs/…]` and
  `Found resource [logback.xml] at [file:<repository>/bundles/sirix-query/build/resources/main/logback.xml]`:
  absolute paths of the machine that built it. A `sirix-cli` native executable built then carried
  the same strings, so the CLI, REST and query executables were all affected when this was found.
  Impact: an artifact discloses its builder's directory layout and user name, and two builds of
  the same inputs in different directories differ.
- Trigger: `--initialize-at-build-time=ch.qos.logback` with logback on the image classpath. Any
  image configured this way reproduces it; `strings <image> | grep 'occurs at'` shows it.
- Root cause: Initializing logback at image build time runs its configuration search inside the
  builder. The search records one status message per `logback.xml` it finds, with the resource's
  URL, in the logger context's status manager. That context is a static of a build-time
  initialized class, so the image heap keeps it, URLs included. Two `logback.xml` files on the
  classpath (core's and query's) add the "occurs multiple times" messages. The classpath URL of a
  build is a host path by construction; nothing in the configuration is wrong except that it runs
  on the builder and its bookkeeping is kept.
- Why tests missed it: No check read the bytes of a built image. The smoke checks dependencies,
  loader behaviour and results, all of which are correct with the strings present; a JVM run
  shows the status messages only on a configuration error.
- Regression test: `NativeLibraryArtifact` NATIVE-505, `check_library.py` `check_host_paths`, with
  `HostPathTest` in `tests/native/test_check_library.py` (a planted path in the binary and in the
  manifest must be reported; a prefix too short to identify a host is refused). Fails before:
  the smoke-recipe image reports `contains the host path <repository>/bundles/sirix-query/build/resources/main/logback.xml]`.
  Passes after: `:sirix-native:verifyNativeLibrary` on `libsirix.so.0`, whose classpath excludes
  logback and binds SLF4J's no-op provider.
- Lesson: [A build-time initialized class keeps what it saw on the builder](../LESSONS.md#lessons-from-failures).
  Search a native artifact's bytes for the builder's own locations before publishing it.
- Open: the `sirix-query` executable keeps build-time logback and therefore its builder's paths.
  [NATIVE-508](../../spec/NATIVE-embedded-c-api.md#native-508--shipped-executables-contain-no-build-host-path)
  closed this for `sirix-cli` and `sirix-rest-api`; changing the remaining one is outside the library target.
