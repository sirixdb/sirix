# Bug: Primitive numeric reads confuse the two payload representations

- Fix / issue: REST-303/305 and PR #1546 CI coverage.
- Symptom: a lazy plain number serialized by `NodeKind` can be reported as a
  different primitive kind and value by `NumberNode.readPrimitiveNumber`.
- Trigger: serialize an Integer, Long or Double through `NodeKind.NUMBER_VALUE`,
  bind its bytes with `NumberNode.readFrom`, and request its primitive payload
  before materializing the ordinary value.
- Root cause: the new lazy branch reused the packed page's tags 0/1. `NodeKind`
  serialization uses 2/3 for Integer/Long and 0/1 for Double/Float. Thus a double
  could be decoded as a zigzag integer, while an actual integer was declined.
- Invariant and affected sites: the primitive marker and payload must agree with
  the ordinary numeric value in heap, lazy and page-bound forms. Only the plain
  lazy branch used the wrong tags; the plain page branch and the named-number
  page/lazy branches already use their representation's correct tags. Consumers
  in `DiffReadValues` and `InternalJsonNodeReadOnlyTrx` now see the same numeric
  kind and value as ordinary reads, with no added allocation or traversal.
- Since 2026-12-06 there is one numbering, not one per representation:
  [FMT-219](../../spec/FMT-disk-format.md#fmt-219--number-type-tags) gives every encoding the
  record codec's table through `io.sirix.node.NumberTypeTag`
  ([write-up](2026-12-06-number-value-heap-tag-table.md)).
- Why tests missed it: the mutation lane selected a budget fixture that read
  page-bound integers only. Existing number wire tests verified writing and
  ordinary decoding, without comparing primitive access to those values.
- Regression test: `NumberNodePrimitiveReadTest`, using independently supplied
  boundary constants and nonintegral values across all three representations.
  Both test methods failed before the two-comparison fix. The test also checks
  output-slot isolation, invalid indexes and ordinary reads after primitive reads.
- Lesson: [numeric representation coverage](../lessons.d/diff-read-lazy-number-tags.md).
- Vision check: restores identical numeric answers across representations without
  changing the persisted format, resource defaults or hot-path allocation.
