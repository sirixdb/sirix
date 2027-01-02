---
section: Fixed
---
- **Change log.** The changes of one commit to one projection are stored in full up to the size limit; just below 2 GiB
  no chunk of them was. Damaged text in a change or in a group of an aggregate is refused instead of read as `U+FFFD`.
