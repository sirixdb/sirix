---
section: Added
---
- **Export and import of a JSON history.** `sirix-cli -l <database> export <file>` writes every
  revision of a database, or of one resource, with commit times, authors, messages, node keys,
  settings and index definitions as documented JSON lines; `import` creates the same resources from
  it, in this or in another installation. The Java API is `io.sirix.transfer.HistoryExport` and
  `HistoryImport`. A cut-off or damaged file is refused with its place and leaves nothing behind. XML
  databases and vector indexes are not covered yet. See `docs/EXPORT_IMPORT.md` (FMT-601 to FMT-605,
  part of FMT-402).
