---
section: Changed
---
- **Page checksums over direct memory are about ten times faster in the native binaries**: 20 µs
  instead of 199 µs for 32 KB. The checksum values, the JVM and the stored bytes are unchanged
  ([write-up](docs/postmortems/2027-01-native-checksum-layout-constants.md)).
