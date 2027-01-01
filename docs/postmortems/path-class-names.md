# Bug: a path class had the name of another path

- Fix / issue: [FMT-504](../../spec/FMT-disk-format.md#fmt-504--the-names-of-a-path-class)
- Symptom: after a store had been opened again, `<p:a xmlns:p="f5a5a608" y="1"><b/></p:a>` had the path classes
  `{f5a5a608}b` and `{f5a5a608}y`. The nodes were right. Everything that goes from a name to its path classes
  answered wrongly, most often with nothing: the PATH and the CAS index asked with a path, path filters, a projection
  asked by path, `PathSummaryReader.match`, and every `//name` of a query, which SirixDB answers from the path summary.
  The NAME index was right, because it is built from the nodes. So were all of them in the process that had written the
  store, because a path class made there still had its name as text.
- Trigger: one of two, in XML only.
  1. A namespace whose Java hash is 0 or −1, and a name without a namespace beside it.
  2. One name whose prefix and local name, or whose namespace and declared prefix, have the same hash and are both
     new: `<Aa:BB xmlns:Aa="u"/>`, an attribute `Aa:BB`, `xmlns:BB="Aa"`.
- Root cause: a path class stores the keys of its names, and both faults gave it a key that was not the key of its name.
  1. "No namespace" was stored as the hash of the empty text, 0. Zero is a key like any other; the number for "no name"
     is −1. The code said that it kept the key "it stored before rather than whatever name happens to own slot 0", but
     the reader looks up every key other than −1.
  2. A path class is made before its first node. Its keys were those that the dictionary *would* give. Each answer was
     right by itself, but nothing was entered between two of them, so two names with one hash were given the same free
     key. The node, made next, entered its names one after the other and had two keys.
- Why tests missed it: the tests with colliding names read the path summary in the process that wrote it, or collided
  two fields or two elements. None had a collision inside one name, none a name at the key 0, and none compared what an
  index answers with a plain tree after a new process.
- A third fault, found by the property test for the first two: `PathSummaryReader.matchDescendants` compared the prefix
  and the local name, `match` the namespace and the local name. So the first gave `{u}a` and an attribute `a` without a
  namespace the same answer. Both now take the classes of the expanded name. No query used it.
- JSON: not affected. A field has one name and no namespace, so neither case exists. The same random histories run over
  field names and found nothing, before and after the repair.
- Fix: a part that a name does not have is stored as −1. A part that it has enters the dictionary with the path class,
  with the count 0, and the node counts it. The entry is the same two records that the node would have made, so a store
  has no record more.
- Regression test: `PathClassNamesTest`, `CollidingNamesPropertyTest`, `CollidingFieldNamesPropertyTest`,
  `CollidingXmlNamesQueryTest`.
  Before the repair 10 of 16 tests for XML names, all 3 documents of the query test and none for field names failed:
  `count(//b)` was 0.
- Lesson: see the fragment `path-class-names.md` in [lessons.d](../lessons.d/README.md).
