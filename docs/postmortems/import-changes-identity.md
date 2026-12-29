# Bug: an import gave unchanged elements the identity of their neighbours

- Fix / issue: reported by a user who loaded law texts; fixed by the pull request that adds this file.
- Symptom: `<l><p>alpha</p><p>beta</p></l>` stored, `<l><p>gamma</p><p>alpha</p><p>beta</p></l>`
  imported with `xn:import`: "alpha" moved from node key 2 to 4, "beta" from 4 to 6, and "gamma" got
  key 2. The history of "alpha" ended in "gamma". With real laws 3 to 185 of about 220 sections lost
  their identity in one version. `jn:import` gave new keys to entries that were only renumbered.
- Trigger: a new entry in front of entries that hold one text each; long texts; numbered entries.
- Root cause:
  1. Elements were compared by the share of matched descendants, except when each of the two had one
     descendant and it was not matched: then the name was enough. So two paragraphs were the same one
     *because* their texts were different, and the ordered pass over all elements paired them by
     position before it reached the equal one.
  2. The ordered pass took the first pair that was similar enough, not the best one. Values of more
     than 50 characters were compared by how often each letter occurs. Two English sentences have
     nearly always more than half of their letters in common, so a text matched its neighbour before
     it was compared with itself.
  3. Each kind was matched for itself over the whole document. An equal subtree was no evidence, and a
     subtree that moved was put together from single matches.
- Fix: `TreeMatcher` decides from strong to weak evidence, and position comes last. XML and JSON share it.
  What it takes from the published algorithms:

  | Algorithm | What is taken | What is not |
  | --- | --- | --- |
  | Chawathe et al. 1996 | the edit script; parents match by the share of matched content; the longest increasing subsequence keeps children in place | leaves matched in one pass over the document, the cause above |
  | XyDiff (Cobena, Abiteboul, Marian 2002) | hashes of subtrees, the heaviest unique ones first, spread to the parents; near linear time | its weights for how far a match is spread |
  | GumTree (Falleri et al. 2014) | equal subtrees top-down, then parents bottom-up by common descendants, then the children of matched parents | the optimal tree edit distance inside small subtrees, cubic in their size |

  A similar text is found through an index of its words, so that nodes without a common word are never
  compared.
- Why tests missed it: the import tests compared the new document only, and some the number of
  operations. None asked which node holds a text afterwards.
- Neighbours checked:

  | Place | Result |
  | --- | --- |
  | `jn:import`, `JsonFMSEImport` | cause 2 and 3; the same matching now |
  | REST, shell, MCP | call the two query functions |
  | `WikipediaImport` | calls the same class |
  | `ExcelDiff`, `HashedDiff`, `jn:diff` | compare two revisions by node key; not affected |

## What it costs and what it keeps

One JVM, `-Xmx2g`; "kept" counts texts that occur once in both documents and keep their key and their
parent. Script: number of operations. Allocation is of the matching and the script without the commit.
Times are of a shared machine and only tell the order of magnitude. n = 400 entries.

  | Case | Kept before | Kept now | Script before | Script now | Time before | Time now | Allocated before | Allocated now |
  | --- | --- | --- | --- | --- | --- | --- | --- | --- |
  | XML, the example above | 0 of 2 | 2 of 2 | 5 | 1 | 6.4 ms | 2.2 ms | 0.1 MB | below 0.1 MB |
  | XML, equal | 400 of 400 | 400 of 400 | 0 | 0 | 22.5 ms | 4.5 ms | 10.9 MB | 1.2 MB |
  | XML, one entry in front | 0 of 400 | 400 of 400 | 401 | 1 | 23.6 ms | 6.2 ms | 12.5 MB | 1.3 MB |
  | XML, renumbered | 0 of 400 | 400 of 400 | 401 | 401 | 57.1 ms | 12.5 ms | 31.0 MB | 3.3 MB |
  | XML, a moved subtree | 234 of 600 | 600 of 600 | 37 | 1 | 66.1 ms | 6.4 ms | 37.6 MB | 1.9 MB |
  | XML, one changed word | 399 of 399 | 399 of 399 | 1 | 1 | 16.2 ms | 3.4 ms | 10.4 MB | 1.3 MB |
  | JSON, the example above | 2 of 2 | 2 of 2 | 1 | 1 | 3.4 ms | 1.7 ms | below 0.1 MB | below 0.1 MB |
  | JSON, equal | 400 of 400 | 400 of 400 | 0 | 0 | 9.4 ms | 2.8 ms | 4.8 MB | 0.7 MB |
  | JSON, one entry in front | 0 of 400 | 400 of 400 | 401 | 1 | 10.0 ms | 3.1 ms | 5.4 MB | 0.7 MB |
  | JSON, renumbered | 0 of 400 | 400 of 400 | 403 | 403 | 35.2 ms | 18.0 ms | 13.9 MB | 2.3 MB |
  | JSON, a moved subtree | 231 of 600 | 600 of 600 | 774 | 1 | 340.7 ms | 8.6 ms | 223.2 MB | 1.5 MB |
  | JSON, one changed word | 399 of 399 | 399 of 399 | 1 | 1 | 6.1 ms | 2.9 ms | 4.5 MB | 0.8 MB |
  | Law, Title 16 | none, it failed | 7,039 of 7,039 texts, 682 of 682 sections | none | 12 | 53.9 s | 0.8 s | 49,190 MB | 101 MB |
  | Law, a bill and its act | 57 of 3,808 texts, 18 of 481 sections | 3,803 of 3,808 texts, 481 of 481 sections | 258 | 3,016 | 579 s | 1.1 s | 471,694 MB | 107 MB |

The script of the bill was shorter before because one operation inserted nearly the whole act anew. The
two times of the old import on law texts were taken while other work ran. A list of 1,000 entries is
imported in a heap of 64 MB before and now.

The law texts are Title 16 of the D.C. Code (682 sections, 2 MB) in two versions five years apart, and a
bill and the act it became, with about 4,900 changed lines; both come from the public repository
[DCCouncil/law-xml](https://github.com/DCCouncil/law-xml). The repository names no licence. Statutes
are in the public domain in the United States as edicts of government; to be safe, no text of it is
stored here.

On 1,800 random pairs of documents, 1,200 in XML and 600 in JSON, no document keeps fewer texts than
before: together 13,149 of 13,213 are kept, and 10,936 were. The steps of the matching were chosen with
1,100 of these pairs; the other 700 were looked at afterwards and show the same. One XML document keeps
47 elements and texts where it kept 48: a long text moved to another branch, and the element around it
follows it.

## Allocation

Bytes for one node of the two documents, for an import of a list over an equal one, warm:

  | Entries | XML, bytes in all | for a node | JSON, bytes in all | for a node |
  | --- | --- | --- | --- | --- |
  | 100 | 240,112 | 594 | 115,040 | 563 |
  | 400 | 911,432 | 568 | 457,144 | 568 |
  | 1,600 | 3,601,336 | 562 | 1,822,640 | 568 |
  | 3,200 | 7,190,712 | 561 | 3,652,520 | 570 |

Before, an XML import of 400 equal entries took about 6,800 bytes for a node. The budget is 1,024. It is
measured in a clean JVM: in the common one, tests that mock classes of the engine had rewritten them, and
the same import counted 7,185 bytes for a node.

The arrays of a tree are 44 bytes for each node, and 8 more if an id attribute is given. The rest
are the values read from the store. No object is made for a node or a pair.

## Decisions taken here, open to the maintainer

- *Position is the last resort, and is used.* A text that was replaced between two kept neighbours keeps
  its key. The other way, a new node for a text with no common word, gives a cleaner history for
  replaced sentences and costs the history of numbers, dates and single words, which are the common
  change of values in JSON.
- *A unique equal subtree beats its place, a small one does not.* The bar is 12 (nodes and letters). A
  lower bar lets "yes" move through the document; a higher one loses short headings.
- *Beside a kept neighbour before the ends of the list.* Equal entries are told apart by what stands
  beside them, and only then by the beginning and the end of the list. The price: a repeated entry at
  the front follows its neighbour when that one moves.
- *The first 4,096 words* of an element or object decide what it is similar to. Without a limit, a long
  text in nested parts is read, kept and sorted once for each level. The price: two long parts that
  begin alike count as similar, whatever follows.
- *The thresholds* are 0.5 of the words anywhere and 0.3 among the children of one parent; a
  word with a letter counts as much as four numbers. They were set on the cases above, not derived.
- *In JSON a name comes before the content (rule 6).* If an object is kept, its member `price` stays the
  same node, also if the old value is now in another member. This is the rule of the branch
  `claude/stranger-first-hour-t9w11z`, taken over here. The price: a value that moved to another member
  of the same or of another object is no moved node. Two objects of an array that exchange their
  contents are matched by what they contain first, and only then by the names in them.
- *An id on one side only decides nothing.* Two different ids still forbid a match, and the same unique
  id forces one. [The first repair](import-with-id-never-ends.md) had kept texts apart in that case;
  the price is that adding ids to a document would end the history of every text in it.
- *`NodeComparisonFactory` and the classes of the old matching are gone*, and with them the parameter
  of `FMSE.createInstance` and `FMSE.createWithIdentifier`. Code that passes its own factory no longer
  compiles. To keep it would mean to keep the matching with the fault, since the factory replaced the
  comparison of single nodes and the repair is that single nodes are not compared any more.
- *Histories written before stay as they are.* No import can tell afterwards which key a paragraph
  should have had. The first import after the update continues from the keys of the head revision.

## Mutation testing

On the lines changed for the faults 2 and 3, `pr_mutation.py run` generated 735 mutants at commit
1a07c2c: 731 detected, 4 not. Two of the four showed that the limit of 4,096 words had neither a rule
nor a test; both exist now, and each test fails with its mutant put in by hand. The other two are
equivalent and have an entry in `.github/mutation-dispositions.toml`. The three mutants of the first
fault are killed.

## Merge with the branch `claude/stranger-first-hour-t9w11z`

That branch changes the same matching for JSON and is meant to reach main first. A trial merge at its
commit `182b1f8` was made and not pushed. It found a fault here: rule 4 of the requirement of that
branch says that one changed member of an object in an array is one update, and between equal objects
the matching here moved an object instead. Rule 4 of JAPI-309 had left equal entries out. It holds for
them now, in XML and JSON, and `ImportSingleEditPropertyTest` tests it. All tests of that branch for
new versions hold with the matching here, `JsonNewVersionOraclePropertyTest` and
`JsonNewVersionFailureTest` included.

  | Conflict | Which side wins, and why |
  | --- | --- |
  | `JsonFMSE.java` | this one. `matchFieldsByName` and `removeMatched` go; `TreeMatcher.matchMembers` does what they do, for every kept object |
  | `JsonFMSEVisitor.java`, changed there and deleted here | deleted. The corrected `countDescendants` served the old comparison of inner nodes, and nothing counts descendants now |
  | `spec/JAPI-java-api.md` | both. The requirement "A new version keeps the identity of its fields" keeps the number that branch gave it, with `TreeMatcher.matchMembers` in its field *Code*; this one adds JAPI-309 and JAPI-310. Rule 6 of JAPI-309 says the same as rule 2 of that requirement and can then be a link to it |
  | `FaultInjectingStorage.java` | both faults stay, `PLANNED` of that branch and `FAULT_OF_NEXT_WRITER` of this one, which also makes a second operation of the same writer fail. The field is the one of that branch, the name of the resource; the comparison here becomes `fault.resourceName.equals(resourceName)` |
  | `sirix-core/build.gradle`, `budget/README.md` | both: each adds one allocation test to the same lists |
  | `JsonFMSEImport.java`, `jn:import` | no conflict; that branch's version, with its repair of a writer that a failed commit leaves open |

- Regression test: `ImportIdentityConformanceTest`, `ImportIdentityPropertyTest`,
  `ImportSingleEditPropertyTest`, `ImportWorkBudgetTest`, `ImportAllocationBudgetTest`.

  ```sh
  ./gradlew :sirix-core:test --tests '*ImportIdentity*' --tests '*ImportWorkBudgetTest'
  ./gradlew :sirix-core:zeroAllocationBudgetTest --tests '*ImportAllocationBudgetTest'
  ```

- Lesson: a matching that takes the first good pair finds position. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through [the lesson fragment](../lessons.d/import-changes-identity.md).
