---
section: Fixed
---
- **A damaged length no longer ends in an out-of-memory error.** Lengths in metadata pages, of strings and of
  big integers are compared with the bytes that remain before anything is allocated for them, and the page is refused
  with the name of the field (FMT-246).
