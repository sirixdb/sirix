---
section: Changed
---
- **Page checksums are computed in a loop of their own.** For pages of more than 240 bytes in a memory
  segment or a direct buffer, XXH3-64 no longer goes through the hash library, which reads memory
  through one virtual call for each 8 bytes. The checksums are the same. A commit of one record
  that verifies the older pages it reads takes 14 percent fewer instructions than with the library.
  A page that the reader of a file holds in a byte buffer is read from that buffer: the first tier of
  the compiler turns a read of a memory segment into about ten calls for each 8 bytes, a read of a
  byte buffer into a few small ones, so the first 2,000 checksums of a process over pages of 4,000
  bytes take about two thirds of the time, and the compiled loop is 4 to 8 percent faster.
  In a native image the loop over a segment read each 8 bytes through a handle that the image did
  not fold, as the hash library does: 18 µs for a page of 1,000 bytes in an image without a profile.
  Its handle is now a constant of the image: 1.0 µs, and 0.9 µs for a page in a byte buffer.
