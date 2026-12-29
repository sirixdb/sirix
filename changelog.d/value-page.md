---
section: Changed
---
- **The value page: symbol tables and whole values left the name page.** The FSST symbol tables and the whole
  text values of projections stand below a page of their own, revision root slot 15, page kind 24, index type 15,
  under the same numbers in JSON (which had them at 1 and 2) and XML (4 and 5). The name page holds names and
  secondary NAME indexes only, and the first NAME index of a resource has number 1 in JSON and 4 in XML. A
  resource that uses neither has no value page. Stores written before must be created anew
  ([FMT-274](../spec/FMT-disk-format.md#fmt-274--value-page) to FMT-277).
