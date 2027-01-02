---
section: Fixed
---
- **A change of GraalVM rebuilds the shared library.** Gradle took `libsirix` for up to date after
  `GRAALVM_HOME` had changed, and kept the one built by the old GraalVM
  ([write-up](docs/postmortems/2027-01-native-library-kept-from-another-graalvm.md)).
