# The value page

The page below revision root slot 15 that holds the dictionaries which are not dictionaries of names. This
document has the design in short, what it costs and brings in counts, and the choices with the price of the
other one. The rules are
[FMT-274](../spec/FMT-disk-format.md#fmt-274--value-page) to
[FMT-277](../spec/FMT-disk-format.md#fmt-277--cost-of-the-value-page).

## Design

The name page held the names of elements, attributes and object fields, the secondary NAME indexes, and two
dictionaries that have nothing to do with names: the FSST symbol tables, and the whole text values of
projections. The project owner proposed to give these two a page of their own.

```text
RevisionRootPage
├─ slot 4   NamePage    dictionaries of names: 0 in JSON, 0 to 3 in XML; then the NAME indexes
└─ slot 15  ValuePage   page kind 24; only if one of the two has a record
            ├─ sub-trie 0   symbol tables                 records of index type 15
            └─ sub-trie 1   whole values of projections   records of index type 15
```

| | Before | Now |
|---|---|---|
| Symbol tables | name page, 1 in JSON, 4 in XML | value page, 0 |
| Whole values of projections | name page, 2 in JSON, 5 in XML | value page, 1 |
| First NAME index of a resource | 3 in JSON, 6 in XML | 1 in JSON, 4 in XML |
| Page that a commit with a new value writes | name page | value page |

- A resource that uses neither has no value page, no reference, and the same revision root as before. The
  page is made with the first key.
- The page stores a bitmap of the sub-tries that are there. An absent one costs nothing, so the numbers need
  not follow one another and a later dictionary takes the next free number. An unknown number is refused by
  name.
- Texts and values are never changed in place. A revision reads with the tables and values below its own
  root. A revert carries on the value page of the revision that it goes back to.
- A reader reads the page at the first document page, table or value, once for all revisions that name it.

Recovery, truncation, export, backup, page tools and erasure are in
[FMT-275](../spec/FMT-disk-format.md#fmt-275--life-of-the-value-page) and
[FMT-276](../spec/FMT-disk-format.md#fmt-276--recovery-export-page-tools-and-erasure-with-a-value-page).

## Nothing is lost

Random histories of commits, rollbacks, reverts, truncations and reopenings run against a model outside the
store. After every step the store is opened again and every revision is compared: each text, name and number,
each cell of the projection. Repeat them with
[StoredValueHistoryDifferentialTest](../bundles/sirix-core/src/test/java/io/sirix/durability/StoredValueHistoryDifferentialTest.java),
[StoredXmlHistoryTest](../bundles/sirix-core/src/test/java/io/sirix/durability/StoredXmlHistoryTest.java) and
[StoredHistoryPowerLossTest](../bundles/sirix-core/src/test/java/io/sirix/crash/StoredHistoryPowerLossTest.java);
`-Dsirix.history.count`, `.steps`, `.seed` and `.crashes` set their size.

| Run | Stores | Histories | Revisions | Differences |
|---|---|---:|---:|---:|
| JSON, seed 1000 | four versioning types, each with symbol tables and dictionaries, with one of the two only | 144 | 1,872 | 0 |
| XML, seed 1000 | the same | 144 | 1,872 | 0 |
| JSON, a crash at every write and sync, seed 2000 | four versioning types | 12 | 2,304 crashed stores | 0 |
| XML, the same | four versioning types | 12 | 1,170 crashed stores | 0 |

48.7 million answers were compared in JSON and 131.8 million in XML. A history of FSST made up to 7 symbol
tables; one of a projection up to 821 keys of values. XML stores never have a symbol table: only strings of
JSON are sampled for one, before this change as well.

One of the 144 JSON histories failed in the first run, on a thread race that is older than this change
([below](#found-on-the-way)). No answer was wrong. The whole series ran again without a failure; the table
counts the second run. A later repeat failed once in the harness: it asked for the index of an older revision
while the resource that holds this index was still being truncated in the background, and got none. No answer
was wrong. The harness now waits for that truncation, and further repeats had no failure.

Every page below the value page is under a checksum
([FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)): the revision root has the one of
the value page, the value page has those of the roots of its two sub-tries, and a record page that has older
fragments lists theirs ([design](FRAGMENT_CHECKSUMS.md)).
[ValuePageFragmentChecksumsTest](../bundles/sirix-core/src/test/java/io/sirix/format/ValuePageFragmentChecksumsTest.java)
computes them again from the bytes of the file, for each versioning type with windows 1, 2, 3 and 8, and changes or
replaces each page that the newest revision needs there. No such read gave an answer.

## Counts

Against the state before (`2909a9dc8`). The stores have 400 records, a sliding snapshot with a restore window
of three, and no byte pipeline, so that a byte that is written is a byte in the file. *Plain* has no symbol
tables and no projection, *FSST* compresses its texts, *projection* keeps many different texts whole. Each commit
changes one number and beside it nothing (*neither*), adds new names, new texts, or both.

### Bytes

Six commits together, then the pages of names and values among them.

| Store | Commits | Before | Now | Name pages before | Name pages and value pages now |
|---|---|---:|---:|---:|---:|
| Plain | neither | 10,085 | 10,086 | 0 | 0 and 0 |
| Plain | names, values, both | 25,889, 9,552, 26,269 | the same | 6, 0, 6 | the same and 0 |
| FSST | neither | 17,460 | 17,526 | 0 | 0 and 0 |
| FSST | names | 44,073 | 43,977 | 6 | 6 and 0 |
| FSST | values | 68,596 | 68,146 | 4 | 0 and 4 |
| FSST | both | 64,619 | 64,645 | 6 | 6 and 6 |
| Projection | neither | 30,292 | 29,320 | 6 | 0 and 0 |
| Projection | names | 26,478 | 26,220 | 6 | 6 and 0 |
| Projection | values | 75,814 | 74,949 | 6 | 0 and 6 |
| Projection | both | 91,780 | 91,656 | 6 | 6 and 6 |
| Both | values | 399,621 | 398,845 | 6 | 0 and 6 |
| Both | both | 395,327 | 395,291 | 6 | 6 and 6 |

- A plain store has the same pages of the same sizes, for its creation and its commits, with one difference. A
  commit whose transaction had looked a name up and changed none wrote a name page of 122 bytes; it writes none
  now. The roots after it reach further back for the name page that they share, which costs one byte once the
  distance passes the limit of a varint: 10,086 for 10,085 in the six commits that change neither.
- Creating the store and loading it: plain 8,200 and 8,200, FSST 10,394 and 10,398, projection 33,387 and 33,148.
- The size of the preallocated file does not change with these sums.

### Page reads

| Reader, cold | Before | Now |
|---|---|---|
| Plain: open, first text | name page | no page of the two |
| Plain: then the first name | none | name page |
| FSST or projection: open, first text | name page | value page |
| FSST or projection: then the first name | none | name page: **one page more in all** |
| Projection only: first value | name page | value page |
| Any: next text, name, value or transaction | none | none |

A page of names or of values is read once for all revisions that name it. The commits, four in a row, with
the caches warm:

| Store | neither | names | values | both |
|---|---|---|---|---|
| Plain | the same | the same | the same | the same |
| FSST | 4 name pages fewer | the same | 6 name pages fewer, 2 value pages | 4 value pages more |
| Projection | the same | the same | 4 value pages more | 4 value pages more |

The value page that a commit wrote is read once by the first reader of the new revision, as is every page
that it wrote: one page read at first use for each commit that adds a value. With cold caches the same holds, one page more for
the value page of the revision before.

### Instructions

Counted with callgrind for the calling thread, in code compiled without the top tier, after enough rounds
that each method is compiled.

| Operation | Before | Now |
|---|---:|---:|
| Read of one text: plain | 5,028 | 5,028 |
| Read of one text: FSST | 5,745 | 5,745 |
| Read of one text: projection | 5,195 | 5,196 |
| Read of one name | 4,172 | 4,172 |
| One value of the dictionary | 18,778 | 17,693 |
| New transaction and one text: plain | 35,690 | 33,679 |
| New transaction and one text: FSST | 44,105 | 42,813 |
| New transaction and one text: projection | 35,764 | 35,630 |
| All caches cleared, one text: plain | 34,801,741 | 34,739,031 |
| All caches cleared, one text: FSST | 53,490,379 | 53,497,587 |
| All caches cleared, one text: projection | 34,789,843 | 34,790,777 |

Commits, in millions, each number a run of its own:

| Commit | Before | Now |
|---|---|---|
| Neither: plain | 35.19 | 35.10 |
| New names: plain | 78.93 | 78.81 |
| New values: plain | 35.22 | 35.22 |
| Both: plain | 80.76, 81.43 | 80.46 |
| Neither: FSST | 35.63, 35.72, 36.59 | 35.51, 36.26 |
| New names: FSST | 79.76 | 78.86 |
| New values: FSST | 200.44, 204.05, 205.77 | 201.08, 206.45 |
| Both: FSST | 230.29 | 229.31, 231.33 |
| Neither: projection | 40.71 | 40.29 |
| New names: projection | 80.18, 82.16 | 79.95, 82.59 |
| New values: projection | 55.40 | 55.29 |
| Both: projection | 104.46, 106.89 | 105.31 |

Two runs of the same commit differ by up to 3 %, more than before and now do. The reads of the first table repeat to a few
instructions; its rows with cleared caches are mostly the clearing. Some of the runs under callgrind ended in a crash
of the JVM, before and now, each in other compiled code; the same programs without callgrind had none in 24 runs of the present code.

### Allocation

Objects and bytes per operation, counted in the heap with a collector that never collects, without the top
tier, on all threads.

| Operation | Before | Now | Why |
|---|---:|---:|---|
| Look at the value page for a document page | - | 0 | |
| Giving out keys for values | - | 0 | |
| Read of one text: plain or projection | 118 | 118 | |
| Read of one text: FSST | 246 | 246 | |
| Read of one name | 30 | 30 | |
| One value of the dictionary | 247 | 247 | |
| New transaction and one text: plain | 4,802 | 4,698 | the reference and the callback of the name page |
| New transaction and one text: FSST | 5,870 | 5,977 | 80: the reference to the value page in the root; 24: the array of the last record page of each sub-trie |
| New transaction and one text: projection | 4,914 | 4,995 | 80: the reference |
| Commit, neither: plain | 364,000 | 363,815 | |
| Commit, new names: plain | 1,479,571 | 1,479,389 | |
| Commit, new values: plain | 362,907 | 362,745 | |
| Commit, both: plain | 1,501,620 | 1,501,418 | |
| Commit, neither: FSST | 374,678 | 371,664 | |
| Commit, new names: FSST | 1,488,664 | 1,487,176 | |
| Commit, new values: FSST | 6,097,673 | 6,098,323 | see below |
| Commit, both: FSST | 6,770,946 | 6,681,031 | see below |
| Commit, neither: projection | 691,139 | 685,780 | |
| Commit, new names: projection | 1,646,032 | 1,641,784 | |
| Commit, new values: projection | 1,039,697 | 1,035,570 | |
| Commit, both: projection | 2,292,003 | 2,289,637 | |

A commit that builds a symbol table varies by up to 3 % between two runs of the same program, in the arrays of
the builder; the difference of these two rows is less than that. A commit of new names allocates more the more
names there are already, before this change as well.

The two rows of 0 are bounds in
[ValuePageAllocationBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/page/ValuePageAllocationBudgetTest.java); the page counts
and the sizes of the reference and the page are bounds in
[ValuePageWorkBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/ValuePageWorkBudgetTest.java). No existing
budget was changed.

## Choices

Each can be decided otherwise until the format is frozen.

| Choice | Why | Price of the other one |
|---|---|---|
| The same numbers in JSON and XML | One table in the specification and no case for the kind of database in the code | Two tables. Nothing is saved |
| A bitmap of the sub-tries | Absent ones cost nothing and later ones need no gapless numbers | A count is one byte shorter and makes an unused dictionary cost a reference |
| Numbers from 2 on are free and refused, not reserved | A reservation without a rule for its contents says nothing | None in bytes. A name now could make a later release choose differently in vain |
| The first NAME index moves to 1 in JSON and 4 in XML | The two numbers would stay unused for ever and need a rule that refuses them. After the freeze it cannot be done. Two more indexes fit | Keeping 3 and 6: two dead numbers in every definition, no stored byte |
| A revert carries on the value page of the older revision | Its pages and headers belong to that page; what came later is not reachable any more | Carrying on the newest one, as the shape table of the row form does: keys are never given out twice, and tables and values that no page names stay reachable for ever |
| No feature bit | One format exists and slot 15 is part of 1.0 | A bit that every reader has to know, for stores that do not exist |
| Names and values are two pages, also in a commit that adds both | Each commit writes only what it changes | One page for both is the state before: 4 bytes less in such a commit, 129 to 155 more in one that adds values only |
| A lookup of a name in a write transaction keeps an unchanged copy of the page and hands it over at the first change | A store with a projection writes no name page for nothing | A name page of about 150 bytes in every commit of such a store, as before |
| The cached page has a key of its position, without a revision | Every revision that names it finds it | Up to three more reads of one page in the first commit after opening |

## Found on the way

Three faults that are older than the value page. None loses data. They are written down here and not
repaired in this change.

- **Closing a database can fail with `Derived maintainer did not stop; sessions remain open`.**
  [DerivedIndexMaintainer.close](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java) waits with
  `worker.join(Duration)` and then asks `worker.isAlive()`. The first returns when the thread has the state
  *terminated*. The JVM sets that state a moment before it clears what the second reads, so a thread that
  is descheduled in between has ended and is alive. Without any code of this project: 19 of 218,314 threads,
  only with more threads than processors. Repair: `if (!worker.join(Duration.ofSeconds(30)))` in place of the
  second question. The database stays open and a second `close` succeeds.
- **Moving an XML record could fail with `projection Dewey order labels are not strictly increasing`**, if the
  resource has a projection and a value of the record was changed earlier in the same transaction. One of 60
  random histories, the same one with and without the value page. The transaction failed and nothing was stored.
  The histories move such records again. In 400 with a projection it did not come back, about half of them
  without Dewey IDs, but nobody has shown which change ended it. Main #1713 (FMT-310) states and repairs the order of moved rows and
  is not part of this branch yet.
- **The mutation lane never passes a change of more than 400 lines that has a `for` loop.** The filter of the
  changed lines runs before the filters of PIT, which drop mutants that cannot matter: the counter of a loop,
  the loop over a collection, `return null` for `return null`. A part therefore records such a mutant of
  another part's line as removed, the part that has the line never sees it, and `judge` in
  [pr_mutation.py](../.github/scripts/pr_mutation.py) reports that no part measured it. For this change: 224
  mutants on the changed lines, 222 detected, 2 [reviewed as equivalent](../.github/mutation-dispositions.toml),
  none failing, and 14 reported in this way. 13 are of the kinds named above; the last, a condition in
  `NodeStorageEngineReader`, was made by hand and `ValuePageStoreConformanceTest` fails with it.

An XML resource writes a name page in every commit, because each write transaction counts the name of the
type `xs:untyped`. The saving of a values-only commit is therefore one of JSON. That was so before.

## Still to be measured

Times, on a quiet machine: the read of one text and the first text after opening, with and without symbol
tables; commits with values only, names only and both; the load of a large document with a projection.
