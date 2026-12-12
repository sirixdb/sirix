---
section: Fixed
---
- Replacing a region before its first lazy read releases its old wire buffer. The table counts the region once and can serialize it after all other deferred regions have been materialized. [Root cause](docs/postmortems/deferred-region-replacement.md)
