# Bug: a position on a reverse axis counted from the wrong end

- Fix / issue: the commit that adds this file.
- Symptom: `$x/ancestor::*[1]` gave the root element, `$x/ancestor::*[last()]` the parent, `$x/preceding::p[1]` the first
  `p` of the document.
- Trigger: a predicate with a position on `ancestor`, `ancestor-or-self` or `preceding` from a stored node, in a program
  compiled by a `SirixCompileChain`.
- Root cause: the query engine expects the nodes of every axis in document order, and turns those of the reverse axes round
  before it counts. The accessors of `SirixTranslator` walked back from the context node, so that the nodes were turned into
  document order.
- Why tests missed it: without a predicate the engine sorted the result of such a step. Tests asked for the nodes of the
  axes and not for positions.
- Repair: `PrecedingInDocumentOrderAxis` goes forward from the root to the context node, and `ReversedNodeStream` turns the
  ancestors round.
- Regression test: `PositionOnAReverseAxisTest` (19 of 31 cases failed before).
- Lesson: test a stream by what reads it first ([lesson](../lessons.d/positions-on-reverse-axes.md)).
