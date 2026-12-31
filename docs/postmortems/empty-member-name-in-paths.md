# Bug: an empty member name had no path and was taken for something else

- Fix / issue: the commit that adds this file. The key of the empty name in a NAME index was solved before, in
  `422e65fd` ([names without a key](name-index-every-name.md)).
- Symptom: `jn:create-path-index($d, '/[]/')` for `[{"":1}]` ended with a `NullPointerException`, and so did a CAS or
  projection index on such a path. With a path index over all paths, `$d[3]."".""` also gave what lies in `a.""`.
  Without any index, `sum(for $r in $d[] return $r.x)` over `[{"":{"x":100}}]` gave 100 and not 0.
- Trigger: a member with the empty name; for the last symptom also one with the name `__array__`.
- Root cause: the same name had three other meanings. In the text of a path, no name before a slash means "at any
  depth", and the parser had no text for the empty name. In the walker of the index routes, the segment of the
  document has no name, and `new QNm(null)` equals `new QNm("")`. In the scan executor, a path node with an empty name
  was an array layer, whose name is a sentinel that a member may have too.
- Why tests missed it: tests of odd names stopped at storing and reading them, and one test per index kind used
  ordinary names. The answers were never compared with those for another name.
- Regression test: `JsonPathTextTest` and `EmptyMemberNameTest`; before, 17 of the 21 cases of the second one failed.
- Lesson: what is absent needs its own mark, not a value that a user may give
  ([lesson](../lessons.d/empty-member-name-in-paths.md)).

## Seen on the way, for ordinary names too

An index changed the answer or the outcome in these cases. Each document is an array of records `D`. They are
repaired: the first three with [QRY-940](index-routes-guess-the-path.md), the last with
[QRY-941](index-and-update-targets.md).

- A CAS index and a predicate over two or more names behind a named object: `D[].a[?$$.c.b eq 1]` with an index on
  `/[]/a/c/b` gave the object `c` in place of `a`, and `D[].a[?$$.c.b eq 1].e` gave nothing. The climb from the
  indexed value in `IndexExpr` ended one object too low, because a named object is one node in place of two.
- A PATH index over all paths: `D[1].t[0].t[1]` gave nothing, and `D[1].t[0].t` the outer array `t`.
- A NAME index over all names: the same two queries ended with a `NullPointerException` in `IndexExpr`.
- With all index kinds, `rename json D[1].x as 'y'` ended with `XUTY0008`, and an insert into `D[3].a` with
  `XUTY0005`.
