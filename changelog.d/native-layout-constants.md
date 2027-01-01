---
section: Changed
---
- **The native binaries read and write stores with fewer instructions**: 15 % fewer to write out a
  store of 5,000 records, 7 % fewer to create it. Varints, index keys, postings and the Java fallback
  decoders no longer go through the interpreted form of a memory access. Stored bytes are unchanged
  ([write-up](docs/postmortems/2027-01-native-checksum-layout-constants.md#the-same-cause-elsewhere)).
