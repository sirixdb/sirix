---
section: Added
---
- Java applications can opt in to [versioned integer history](docs/COVERING_LONG_HISTORY.md)
  when creating a JSON resource. Integer values commit with the document in
  the existing node-history index. Older engines reject opted-in resources.
