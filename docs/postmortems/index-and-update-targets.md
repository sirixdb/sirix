# Bug: an update was refused because the document had an index

- Fix / issue: the commit that adds this file
  ([QRY-941](../../spec/QRY-query-execution.md#qry-941--an-index-does-not-change-an-update)); the insert was repaired
  together with [QRY-940](index-routes-guess-the-path.md).
- Symptom: with a PATH or NAME index, `rename json D[1].x as 'y'` ended with `XUTY0008: Target item is atomic value -1`,
  and `insert json {"z":1} into D[3].a`, an array, with `XUTY0005`. Without any index,
  `rename json D[1].nowhere as 'y'` ended with `IllegalArgumentException: Illegal child position: 0` if no record had
  the member. With an index, `delete json D[1].t[-1]` could remove the last element; without one it is refused.
- Trigger: an update whose target is a path that an index serves, or a name that no path of the document has.
- Root cause: two. The target of a rename, delete or replace is a place, a record and a member. The compiler takes both
  out of the last step of the target, but the walker had replaced that step by a lookup, so the compiler took the parts
  of the lookup: its revision, which is -1 for the newest one. An empty sequence, put there for an unknown name, has no
  parts at all. For the insert, a lookup returned its one result as a sequence of one. An array that is an item of its
  own is a target, a sequence is not.
- Why tests missed it: updates were tested without an index, and the index tests read only.
- Fix: the walker leaves the last step of such a target alone. The record before it may still come from an index. A
  lookup with one result returns the item itself.
- Regression test: `IndexUpdatesTest` and `IndexUpdatesPropertyTest`. In the commit before this one, which already
  has QRY-940, five of their 15 cases failed, the property on its first document.
- Seen and left: `delete json D[1].t[]` and `replace json value of D[1].t[] with 5` end with a `NullPointerException`
  in Brackit, with an index and without one, because the position is absent. Both statements end with a
  `ClassCastException` for a member of a value that is no object, such as `D[1].n.a` over a number; `rename json`
  raises XUTY0008 there. None of them changes anything in the document.
- Lesson: a rewrite of an expression asks who reads it ([lesson](../lessons.d/index-and-update-targets.md)).
