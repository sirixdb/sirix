---
section: Changed
---
- **The native x64 binaries need a processor that shows CLMUL** beside AVX2, and run CRC32C on the
  processor's own instruction. Every Intel and AMD processor with AVX2 has it; a virtual machine must
  show it, with the CPU type `host` or `Haswell`. Otherwise `sirix-cli` and `sirix-rest-api` end with a
  message that lists the features they require
  ([processor and virtual machine](docs/NATIVE_IMAGE.md#processor-and-virtual-machine)). The jars and
  arm64 builds are not affected.
