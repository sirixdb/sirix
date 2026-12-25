---
section: Fixed
---
- **Sums, minima and maxima over a number column no longer allocate on processors without AVX-512.**
  With AVX2 each column read allocated 128 bytes, twice a boxed vector. The results were right
  ([write-up](docs/postmortems/2026-12-number-column-extreme-allocation.md)).
