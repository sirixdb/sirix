---
section: Added
---
- **XML queries read projection indexes.** Filters, `count`, `sum`, `avg`, `min`, `max`, grouping, sorting with a limit and
  results made of a few fields are answered from the index, for path expressions and for FLWOR loops. The answer, and
  any error, is the same as without an index; where the index cannot give it, the query reads the document.
