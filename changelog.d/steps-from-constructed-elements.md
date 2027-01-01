---
section: Fixed
---
- **Paths from constructed elements.** `let $r := <r><a/></r> return $r/a` failed with a `ClassCastException` on every
  axis but `attribute` in a query context with an XML store.
