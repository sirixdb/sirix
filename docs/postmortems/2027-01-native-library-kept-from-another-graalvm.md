# Bug: after a change of GraalVM Gradle kept the shared library of the old one

- Fix / issue: `graalvmRelease` in `bundles/sirix-native/build.gradle`; no issue number. Found when a library built for a comparison of two GraalVM editions had the size of the other edition's.
- Symptom: `:sirix-native:verifyNativeLibrary` with another `GRAALVM_HOME` reported `nativeSharedLibrary` as up to date, checked the library of the previous GraalVM and passed. Fresh checkouts, and so the workflows, were not affected.
- Trigger: build the library, point `GRAALVM_HOME` to another GraalVM, build again in the same directory.
- Root cause: `nativeSharedLibrary` and `compileNativeEngineProbe` look for the GraalVM tools in `doFirst`. Gradle compares declared inputs only, and the installation was not among them. The manifest names the toolchain that built the library, so NATIVE-503 found library and manifest in agreement.
- Why tests missed it: every check starts from the built file, and every workflow from an empty directory. Nothing built twice with different tools.
- Regression test: none that runs by itself; the steps below are the evidence. An automatic one would have to run Gradle inside a test, which no test of this module does.
- Lesson: a program that a Gradle task starts is an input of that task. See [LESSONS](../LESSONS.md).

## Before and after

Two stand-ins for a GraalVM whose tools only write the name of their `release` file into the library, called
one after the other in one directory with `:sirix-native:nativeSharedLibrary`:

| Build with | Before: task, library from | After: task, library from |
|---|---|---|
| One | runs, One | runs, One |
| One, at another path | | up to date, One |
| Two | **up to date, One** | runs, Two |
| Two again | | up to date, Two |
| One | | runs, One |

`compileNativeEngineProbe`, which uses the `javac` of the GraalVM, does the same. Without a GraalVM the other
tasks of the module still run, and the two end with the message that names `GRAALVM_HOME`.

With the real tools `:sirix-native:verifyNativeLibrary` ran in one directory with GraalVM CE 25.6.5.1 and then
with Oracle GraalVM 25.6.5.1. The second run built the library again, and the manifest names the GraalVM of
each run.
