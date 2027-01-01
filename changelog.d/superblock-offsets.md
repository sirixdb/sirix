---
section: Changed
---
- **The offsets in the superblock are compared.** A file whose superblock names other offsets for its first beacon
  or its first page than this version uses is refused. Before, the fields were stored but not read (FMT-102).
