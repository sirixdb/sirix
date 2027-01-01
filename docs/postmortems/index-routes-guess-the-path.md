# Bug: an index gave another answer than the scan

- Fix / issue: the commit that adds this file ([QRY-940](../../spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives)).
- Symptom: with a CAS index, `D[].a[?$$.c.b eq 1]` gave the object `c` and not `a`, `D[].a[?$$.c.b eq 1].e` gave
  nothing, `D[].a[][?$$.c.b eq 1]` gave objects of another path, and `ne` ended with an `IllegalStateException`. With a
  PATH index, `D[1].t[0].t` gave the outer array, `for $x in D[2].t` one array in place of its elements, and
  `where $r.c.b eq 1` an error for `$r` of a `for`. With a NAME index, `D[1].t[0].t[1]` ended with a
  `NullPointerException`. With a CAS index over texts, `$$.n lt 'z'` left out the items whose `n` is null.
- Trigger: a filter over two or more names; an array inside of an array; a name twice in one path; a variable of a
  `for`; one single result that is an array; null under an upper bound.
- Root cause: the walkers collected names and positions in one map from name to positions, and `IndexExpr` rebuilt the
  path from it. A map cannot hold a name twice, or an array in an array. The climb from the indexed value to the
  item counted levels by the kinds of nodes, from the time when a member and its value were two nodes. The comparison
  was kept in a field of the walker, so an upper bound of one filter could reach the next one.
- Why tests missed it: each index test had one name in the filter and expected rows written by hand. No test held the
  answer against the one without the index, and the budget tests check work, not other shapes.
- Fix: the path is read as a list of steps, or the rewrite is given up. Each step is one move to the parent. The
  bound of the item is a number of steps. Null is found by comparing the number of entries with the number of nodes
  that the path summary counts.
- Truth values: the comparison of the query library takes `true` as the lower one, XQuery takes `false`, and so does
  the index. A filter such as `[?$$.u lt true()]` gave no item without the index and the `false` ones with it. It is
  left to the scan until the library is right; `eq` still uses the index. The random filters of the property test
  compared numbers and texts only, so `IndexFormsTest` has truth values as well.
- Repeated name: `D.a.k[-2]` over `{"a":{"k":[1,2],"k":[1]}}` was an error with an index and `1` without. The check
  of positions from the end reads the first member of a name, as the scan does; the lookup also met the second one,
  whose array is shorter. It passes over such an array now. `IndexFormsTest` has the case.
- Growth: the first repair let the list of node keys grow to its exact size for each entry of the index, so a range
  over many values copied the list once for each value. `IndexKeysTest` bounds the memory of such a lookup.
- Regression test: `IndexAnswersPropertyTest` fails on its first document without the repair, and `IndexAnswersTest`
  has the cases above.
- Work: `IndexRouteWorkBudgetTest` counts the moves of the cursor for 1,000 records. The repair moves it less often in
  each row, and a lookup opens no path summary any more. Only a filter with an upper bound alone over texts opens one,
  as before, and reads the other entries of its path when something is missing.

  | Lookup | Moves before | Moves after |
  |---|---:|---:|
  | CAS `[].id[?$$.v eq 7]`, 1 result | 17 | 4 |
  | CAS `[].a.b[?$$.c eq 7]`, 100 results | 2,200 | 600 |
  | CAS `[5].a.b[?$$.c eq 5]`, 1 of 100 | 918 | 906 |
  | PATH `[].a.b.c`, 1,000 results | 7,000 | 1,000 |
  | PATH `[].a.t[]`, 2,000 results | 10,000 | 5,000 |
  | PATH `[7].a.b`, 1 of 1,000 | 9,982 | 9,980 |
  | NAME `[].a.b.c`, 1,000 results | 7,000 | 2,000 |

- Choices: without DeweyIDs the answer comes by node key; the other way is a scan for each such resource.
- PATH and NAME still gave a repeated member twice after this repair
  ([write-up](path-and-name-lookups-give-a-hidden-member.md)).
- Lesson: hold an index against the scan for random queries ([lesson](../lessons.d/index-routes-guess-the-path.md)).
