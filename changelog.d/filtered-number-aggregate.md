---
section: Added
---
- **Filtered sums, minima, maxima and averages without a projection index read the number columns
  instead of the records.** `sum(for $r in SRC where $r.x ge 10 and $r.x lt 20 return $r.x)`, and the
  same with `min`, `max` and `avg`, take each page's answer from its number column when that column
  holds every value of `x` the page stores. A page with a decimal, a double, an integer outside the
  range of a long or a second field of the same name under another path is answered from its records,
  as before. The results do not change. `-Dsirix.scan.regionsOnly=false` switches the route off
  together with the filtered count's
  ([QRY-901](spec/QRY-query-execution.md#qry-901--aggregates-the-number-column-answers) to
  [QRY-905](spec/QRY-query-execution.md#qry-905--cost-switch-and-kernel-boundary)).
