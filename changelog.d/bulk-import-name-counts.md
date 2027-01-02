---
section: Fixed
---
- **A bulk import counts every field name right** — an import with more than 511 different field names could count
  one occurrence of a name for the first name of the document. Later a field could lose its name, or the import was
  refused ([write-up](docs/postmortems/bulk-import-name-counts.md)).
