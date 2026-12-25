---
kind: row
---
| Every cursor move copied the node's DeweyID out of the page, although every other field of the bound record is read from the page on demand and few callers read the DeweyID. The code called the copy lazy because it left out the parsing. | Compare what a hot path allocates with an optional feature switched on and off, over the same document, and require equal bytes until the feature is used. Give every field of a page-bound record the same lifetime: read on demand while bound, materialized when it leaves the page. | [Copied DeweyID](postmortems/cursor-move-copies-dewey-id.md), `CursorDeweyIdAllocationBudgetTest` |
