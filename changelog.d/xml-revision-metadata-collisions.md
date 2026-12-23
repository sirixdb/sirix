---
section: Fixed
---
- XML full metadata uses the existing REST namespace for revision attributes and the virtual ID, including standalone serialization. Stored prefix bindings are preserved and stored attributes conflicting with generated expanded names are rejected before the affected start tag. Revision decimal output handles the full signed integer range.

- XML metadata namespace resolution maintains traversal scope, avoiding repeated ancestor scans on deep documents.
