# Bug: a rename that no hash and no diff shows

- Fix / issue: case 8 of the [loss search](../../LOSS-SEARCH.md); TXN-909 clauses 7 to 9.
- Symptom: a member, element, attribute, namespace or processing instruction gets another name, the commit succeeds,
  and the stored hashes of the record and of all its ancestors are the ones from before. The hashed diff, the full diff
  and the flat diff between the two revisions report nothing. Whoever copies or synchronises by hash or by diff
  keeps the old name.
- Trigger: two names with the same Java string hash, as "AaBB" and "BBBB". Rename the record from the first one to any
  other name and from there to the second one, in one transaction or in several.
- Root cause: the own hash covered the 32-bit key of the name, and the comparisons of two revisions compared the keys.
  A key identifies a name within one revision only. The entry of a removed name is released (FMT-503), and the next
  name with the same string hash gets its key. A direct rename was right since the new name gets its key before the old
  one is released; with a name in between, the key was free again. In the other direction a name that came back with
  another key changed the hashes of a document that was the same as before.
- Why tests missed it: the tests of renames used names with different string hashes, where the key tells them apart. The
  tests of colliding names checked the dictionary and the path classes within a revision, and never compared two
  revisions. The recomputation that the hash tests use read the same keys as the code.
- Regression test: `NameInNodeHashTest` (89 cases) and
  `LossSearchFindingsTest.aNameThatGetsTheKeyOfARemovedOneIsADifference`. The recomputation in `RollingHashOracle`
  now takes the texts of the names from the dictionary and the formula from the specification.
- Lesson: a key that can be given away again identifies something only together with its revision. Whatever is stored for
  comparison with another revision, or compares two, takes the text
  ([lesson](../LESSONS.md), fragment `name-key-in-node-hash`).

## Cost

Instructions counted with callgrind, in millions, simple compiler, the smallest of three windows. Two processes that run
the same code differ by about 2 percent, some of these loads by more.

| Work | Before | After |
| --- | --- | --- |
| load of a JSON document with hashes | 184.5 | 184.8 |
| load of an XML document with hashes | 207.0 | 207.9 |
| change and commit of one JSON record | 36.5 | 36.6 |
| change and commit of one XML record | 14.5 | 14.7 |
| inserts of single records | 190.3 | 187.5 |
| removals of single records | 256.0 | 256.7 |
| renames | 64.1 | 62.3 |
| scan that asks each JSON node for its hash | 152.3 | 157.1 |
| scan that asks each XML node for its hash | 87.3 | 83.0 |
| full diff of two revisions | 311.0 | 323.2 |
| hashed diff of two revisions | 25.1 | 22.1 |

The two that read names and nothing else, a scan that only asks for hashes and a full diff, take about 3 to 4 percent
more. Loads, commits and single edits stay within the difference between two processes.

## Mutations

21 changes were made by hand to the new logic. 14 were caught at once. Three showed a gap and got a test: a name that
gains or loses a prefix or a namespace, and a key that stands for two names in two dictionaries, once in a diff and once
in a reader. Four change no answer:

- `NameHash.place` always 0: the two small tables then hold one name for each dictionary, and the rest is looked up.
- The memo of hashes used with an intent log: a writer answers `getNameHash` itself and never gets there.
- The hash of a namespace computed although it is stored: both are the same value.
- No name part in the captured hash of a removed leaf: only a text gets there, when a move merges it into its neighbour,
  and a text has no name.
