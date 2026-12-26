---
section: Fixed
---
- **Records no longer disappear from a page whose values have grown.** Under every versioning type except
  `FULL`, also with the default settings, a new revision could miss records that nobody had changed. It
  happened when the values of one page, up to 1,024 records, grew by updates until they no longer fitted
  into it together, or when a long string fitted only because `StringCompressionType.FSST` had
  compressed it. There was no error. Revisions written before the loss still hold the values. A
  resource whose values grew this way may already miss records: compare it with its earlier revisions,
  or create it again from its source.
