---
section: Added
---
- On 64-bit Linux, FileChannel readers can verify direct page buffers
  with [a trusted system libxxhash](docs/NATIVE_IMAGE.md#optional-xxh3-page-verification).
  Java remains the default. The page format and stored checksums stay unchanged.
