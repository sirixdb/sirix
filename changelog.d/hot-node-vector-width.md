---
section: Fixed
---
- **HOT index lookups no longer allocate on processors with 128-bit vectors** (Apple Silicon,
  Graviton and other AArch64 machines without wider vectors). The search in an indirect index page and
  the gather of its key bits were written for 256-bit vectors, and a guard that should have protected
  narrower processors could never take effect: most pages a lookup passed allocated 256 to about 1,500
  bytes in the Vector API's Java code. Such processors now take a form of their own that allocates
  nothing. Results, the stored format and the code for wider vectors are unchanged
  ([write-up](docs/postmortems/2026-12-25-hot-node-vector-width.md),
  [CONV-310](spec/CONV-conventions.md#conv-310--kernels-with-a-pinned-vector-width)).
