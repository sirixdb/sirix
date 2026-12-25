---
section: Changed
---
- **Scans of packed columns take a plain loop on processors with 128-bit vectors** (Apple Silicon and
  AArch64 servers without wider vectors, and x86 without AVX2). With two values per vector, unpacking a
  column and collecting a comparison into match bits cost more than the loop, and on x86 they also ran in
  the Vector API's Java code and allocated. The loops that select packed values and count ALP-RD doubles
  check the bounds of a page once per range instead of once per value. Results and the stored format are
  unchanged, and so is every kernel on processors with 256 or 512 bits, where the widest vectors were
  measured to be the right choice
  ([measurements](docs/bench/VECTOR_WIDTHS.md),
  [CONV-311](spec/CONV-conventions.md#conv-311--kernels-that-follow-the-processors-vector-width)).
