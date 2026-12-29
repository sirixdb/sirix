---
kind: row
---
| An import replaced a whole order when one of its fields changed. Name and value had become one record, but the count that decides whether two objects match still took a field for two. The tests compared the resulting document only, which is right whatever is matched. | When two records become one, check each place that counts by the role of a kind. Test a difference by its operations and node keys, not only by the document it leads to; use the document a user would write first. | [Import counted a field twice](postmortems/import-counted-a-field-twice.md), `JsonNewVersionTest`, `JsonNewVersionPropertyTest` |
