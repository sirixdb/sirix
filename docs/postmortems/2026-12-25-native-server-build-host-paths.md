# Bug: the native REST server ships its builder's paths

- Fix / issue: [#1613](https://github.com/sirixdb/sirix/issues/1613)
- Symptom: `sirix-rest-api` contained the absolute paths of the `sirix-core` and `sirix-query` jars it was
  built from and of eleven jars in the builder's GraalVM directory. Anyone who downloads a release binary
  can read them.
- Trigger: any `:sirix-rest-api:nativeCompile`; `strings sirix-rest-api | grep -E 'logback.xml|lib/svm'`.
- Root cause: two independent ones.
  1. `--initialize-at-build-time=ch.qos.logback` ran logback's set-up inside the image builder, as in
     [`sirix-cli`](2026-12-22-native-cli-build-host-paths.md). The configured context remembers where it
     found its configuration.
  2. Vert.x can compile a verticle from a `.java` file. That code looks up the JDK's compiler as a service, so
     the image contained javac, and javac's file manager reads modules. The module layer of every image
     lists the builder's own modules. Their locations are cleared, but once module reading is
     reachable the image also keeps each module's reader, which holds the path of its jar.
     `-H:AbortOnTypeReachable=jdk.internal.module.ModuleReferences$JarModuleReader` prints this chain.
- Why tests missed it: only `sirix-cli` was searched. The issue assumed that the server had the CLI's defect;
  moving logging to run time, the CLI's fix, left the second group of paths in place.
- Regression test: `python3 tests/native/check_executable.py --server <sirix-rest-api>`
  ([NATIVE-508](../../spec/NATIVE-embedded-c-api.md#native-508--shipped-executables-contain-no-build-host-path)),
  run in CI on the built server. On an image of `0f01d501e` it reports both groups of paths. Its logging
  half passes on both images, which is the evidence that the log output did not change.
- Lesson: [measure the artifact after the fix](../LESSONS.md).

## Second effect of the fix

As for the CLI, logback would now print its set-up notes on standard output when the server starts.
`silenceEmbeddedLoggingSetup` prevents that in the native executable, so its main class is now
`io.sirix.rest.MainKt`, which calls it and then starts the same launcher with the same arguments.

## Two wrong turns

The first explanation of the second group was that `-H:IncludeResources=.*\.properties$` also matches
files in GraalVM's jars. Excluding those files changed nothing; the reachability trace then named the
compiler. Excluding the service `javax.tools.JavaCompiler` changed nothing either, because the JDK also
offers the compiler as a `javax.tools.Tool`. Excluding the provider, `JavacTool`, covers both.

## Not fixed here

The `sirix-query` image (`sirix-bench`, `sirix-shell`) still initializes logback at build time and is not
checked.
