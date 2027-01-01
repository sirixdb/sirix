# Bug: `xn:diff` did not see the nodes beside an unchanged first top-level node

- Fix / issue: [#1679](https://github.com/sirixdb/sirix/pull/1679); found there when `XmlDiffScriptPropertyTest` stopped leaving out nodes beside the root element, as [#1652](https://github.com/sirixdb/sirix/issues/1652) asks; [QRY-901](../../spec/QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second).
- Symptom: on a resource with node hashes, `xn:diff` answered the empty sequence for two revisions that differ in a comment behind the root element, and every XML diff of the Java API reported no difference. A script for a new root element could insert it and delete the old one, which is refused, because insertions are applied first.
- Trigger: store `<r/>`, insert a comment after it, ask for the diff of the two revisions.
- Root cause: a diff of whole documents starts at the first child of the document node, and equal hashes there ended it. Equal hashes say that this node's subtree is equal. They say nothing about its siblings, and the document node was taken to have one child. The script writer had the same assumption in another form: it writes each difference by itself, but the root element of a document cannot be added before the old one is gone.
- Why tests missed it: the property test left nodes beside the root element out, with a reference to #1652, and the example of a comment behind the root used a resource without hashes.
- Regression test: `XmlTopLevelNodeDiffTest` (`:sirix-core:test`); `XmlDiffScriptPropertyTest`, `XmlDiffScriptTest` (`:sirix-query:test`).
- Lesson: an input that a property test leaves out because of a known fault hides every other fault of that input too. Remove the exception in the change that repairs the fault, and look at what else appears. See [LESSONS](../LESSONS.md).

## Review follow-up: repeated top-level searches

Root replacement also searched the ordered old child list once per new child, and searched both
child lists once per diff tuple. Retaining 10,000 comments beside a replaced root therefore required
about 50 million position comparisons. The lookup work must grow linearly with the top-level nodes
and diff tuples while preserving the QRY-901 script, including the absent-node position of -1.

The ordered lists served both iteration and lookup; a primitive old-key position map and new-key
membership set now serve lookup while the lists retain the original iteration order. Existing
`XmlDiffScriptTest.theNodesThatStayBesideAReplacedRootElementAreNotWritten` cases check operations
and replay beside comments and processing instructions on both sides, including inserted nodes.
Those behavior tests could not expose quadratic work: their small inputs and output assertions
cover correctness rather than scaling. No failing-before performance measurement is claimed.
