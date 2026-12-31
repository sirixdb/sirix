# Bug: `where` had its own rules in the vectorized route

- Fix / issue: round 3 of the fault repairs for 1.0;
  [QRY-208](../../spec/QRY-query-execution.md#qry-208--the-vectorized-route-decides-where-as-the-interpreter-does)
- Symptom: The same query gave another answer, or an answer in place of an error, when the vectorized executor ran it.

  | `where` | values | interpreter | executor |
  |---|---|---|---|
  | `$r.n` | 1, 2, 0 | 2 | 0 |
  | `not($r.n)` | 1, 2, 0 | 1 | 3 |
  | `$r.a` | an array | `FOTY0012` | 0 |
  | `$r.t gt 3` | texts | `XPTY0004` | 0 |
  | `$r.i ne 1` | 1, 2.5, 3 | 2 | `BIDY0300` |
  | `$r.m eq 'x'` | 1, "x", null | `XPTY0004` | 1 |
  | `$r.m ne 1` | 1, "x", null | 2, now `XPTY0004` | 0, now `XPTY0004` |

  The interpreter had two faults of its own: `ne` between a text and a number was true, and a stored decimal between
  -1 and 1 was false as a condition.
- Trigger: A field that holds null, or values of more than one type, or a condition that is not a comparison. Every
  resource, with and without indexes.
- Root cause: The executor loaded a value only if it had the type of the literal. Every other value was stored as
  "missing", which answers false. So the information that would have raised the error was gone before the condition
  was evaluated. The routes that leave out whole pages, or whole records, did the same one step earlier: a summary of
  the texts of a page says nothing about the numbers on it, and a scan that goes by one field never meets a record
  without that field, where the interpreter evaluates the other conditions. A projection index looks a member up by
  the path of the field; a member with an array has the path of the array, so its row says "missing" too.
- Why tests missed it: The comparisons of executor and interpreter used documents in which every field had one type.
- Regression test: `WhereConditionPropertyTest` compares both for random documents and random conditions, for the four
  versioning types, with and without path statistics, with a projection index, and for two revisions.
  `WhereConditionTest` has the table cell by cell. On the code before the repair the property fails, and 59 of the 86
  cases do.
- Lesson: see [LESSONS](../LESSONS.md): a value that a fast route cannot judge is not a missing value.

## Choices

- A query that cannot be decided is refused before it has a result, and the interpreter runs it. It costs the scan so
  far, which ends at the first such value, and the interpreter. The other way, raising the error in the executor, would
  have to rebuild the wording and the order of the errors of the interpreter.
- For a conjunction whose scanned field is missing in some records, each condition that the interpreter evaluates there
  is counted once in a revision, from the columns. No page is read for it that the query does not read. A field that
  every record has needs none of it.
- The kinds of all values of a page are at the front of its body. A read of the text summary now takes 2,048 bytes in
  the first read where it took 256, and still one read. Another place for the kinds would have been a new column,
  which is a change of the stored bytes.
- A page whose field also has other types, in the records or in nested objects of the same page, is no longer left out
  by its text summary. The summary has names, not paths.
- `ne` between a text and a number or a truth value is an error, in both. `eq` between them is still false in both,
  because that comparison belongs to the Brackit library.
- An index column of a field that holds arrays somewhere is not used, unless it is a column of sets. A mark in the
  index would allow it, and would change the stored bytes.
