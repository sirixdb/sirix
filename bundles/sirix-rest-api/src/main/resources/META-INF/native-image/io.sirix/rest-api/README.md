# GraalVM native-image configuration for the SirixDB REST API

GraalVM reads this directory while `./gradlew :sirix-rest-api:nativeCompile` builds the
`sirix-rest-api` image — the binary a release attaches for Linux x64. The toolchain, the build
modes, the profile-guided release build and the local recipe are documented in
[`docs/NATIVE_IMAGE.md`](../../../../../../../../../docs/NATIVE_IMAGE.md); what a release must
attach and how it is tested is specified in
[OPS-101 to OPS-104](../../../../../../../../../spec/OPS-operations.md).

The build arguments come from `native-image.properties` here and from the `graalvmNative` block of
the module's [`build.gradle`](../../../../../../../build.gradle); the reachability metadata is in
`reflect-config.json`, `resource-config.json`, `jni-config.json`, `serialization-config.json`,
`proxy-config.json` and `predefined-classes-config.json`. Those files are the record; this README
does not restate them.
