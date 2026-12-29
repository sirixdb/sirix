---
section: Changed
---
- **Page checksums are computed in a loop of their own.** For pages of more than 240 bytes in a memory
  segment or a direct buffer, XXH3-64 no longer goes through the hash library, which reads memory
  through one virtual call for each 8 bytes. The checksums are the same. A commit of one record
  that verifies the older pages it reads takes 14 percent fewer instructions than with the library.
