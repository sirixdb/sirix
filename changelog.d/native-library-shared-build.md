---
section: Added
---
- **libsirix shared-library build, an ABI 0 preview (Linux x64).** The new `:sirix-native` module
  builds `libsirix.so.0` from the core and query engine with the pinned GraalVM:
  `./gradlew :sirix-native:verifyNativeLibrary`. The binary exports exactly the 30 functions of
  `include/sirix.h`, needs no JVM and depends only on `libc`, `libm` and `libz`. It is a preview:
  `sirix_abi_version` reports ABI 0.1, `sirix_capabilities` reports none, and every other function
  returns `SIRIX_UNSUPPORTED`. A manifest beside it records size, hash, dependencies, exported
  symbols, toolchain and the hash of every classpath artifact. The existing native executables are
  unchanged. See [the NATIVE chapter](spec/NATIVE-embedded-c-api.md#25-shared-library-build-artifact)
  and [the checks](tests/native/LIBRARY.md).
