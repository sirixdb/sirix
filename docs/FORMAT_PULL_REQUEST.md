# Pull request text: the 1.0 on-disk format

The text for the pull request of this branch, in the order of the template. How the parts were joined, all counts and the
ways to take a part out are in [FORMAT_INTEGRATION.md](FORMAT_INTEGRATION.md).

## What does this PR do?

It joins seven parts of the 1.0 on-disk format and the repairs of the [format audit](FORMAT_FREEZE_AUDIT.md) on current
main. A store takes about half of the bytes (SH1 with 100,000 contracts 465.3 → 255.6 MB, 100,000 orders with three indexes
103.9 → 55.5 MB), a commit of 1, 200 and 5,000 records writes 4 %, 40 % and 46 % fewer, and a damaged page is reported instead of read as a
shorter answer. There is one format: a store written before is refused with a message, and nothing reads or converts it.

## Related issue

Refs #1360 (the format chapter). **Nothing is closed by this text alone:**

* #1670 (wrong answers after a revert) is finished in part 5 by VER-207, VER-208 and TXN-406, with the three limits the
  issue names itself. Its own pull request, #1673, is part of this branch with its last state and the repairs of what
  its review had left open; it can be closed when this one is merged.
* #1395 (the parent keeps the whole fragment chain) is **not** finished. Part 7 stores the chain in fewer bytes and still
  stores it.
* #1622 (a corpus of released stores) is **not** finished. The two fixture archives are its start, not the frozen corpus.

## Type of change

Breaking change (the bytes of a store) and performance improvement.

## The parts

Every part is of contract class **new-default**: it changes persisted bytes that every user gets. Each needs the
maintainer's explicit decision; [what is decided](#needs-the-maintainers-decision) is said below.

### 1. A commit stores no index page that did not change

TXN-313. Main has this since #1692, and main's version is the one here. The branch adds the limit of a leaf (part 2) in front
of it.

### 2. Change log as columns and flag blocks

FMT-237, FMT-238, FMT-239. The leaves of the change log hold one column per field and a block of flags. Leaves for the SH1
100k store shrink to about a quarter. [Design and costs](CHANGE_LOG_ENCODING.md).

### 3. Integer forms of projection columns

FMT-240. A column of integers, times or dates is stored in the narrowest of a few forms. A value that a form cannot hold
exactly takes the ordinary form or marks the column. [Design and costs](PROJECTION_INTEGER_FORMS.md).

### 4. Temporal aggregates in narrow columns

FMT-601 to FMT-605. Sums, counts and extrema per group and time are stored in the width they need. Leaves shrink to about a
fifth. [Design and costs](TEMPORAL_AGGREGATE_BYTES.md).

### 5. Node history

FMT-241 to FMT-244, VER-104, VER-207, VER-208, TXN-406. A page of its own kind holds which revisions changed a node, as lists of gaps;
nodes that change together share a list. The history, the temporal axes and the history copy are right after a revert.
[Design and costs](NODE_HISTORY_LAYOUT_STUDY.md). The corrected answers alone would be of class **restore**.

### 6. Index leaves in sections

FMT-233 to FMT-236. A stored leaf of an index keeps keys, lengths and values in sections and is searched in this form. To pay
for the packing, a commit searches the entries it carries forward in order, and a leaf is rebuilt from its fragments without a
key array for each entry.
[Design and costs](HOT_LEAF_SECTIONS.md).

### 7. Compact parent pages

FMT-228 to FMT-232, VER-305, VER-306, TXN-619. A parent page stores its references in one block with a common base.
[Design and costs](COMPACT_REFERENCE_BLOCK.md). **Open until the timing**, and removable.

### 8. Repairs of the format audit

FMT-102, FMT-224, FMT-227, FMT-245 to FMT-248, FMT-305, FMT-502, FMT-503, CONF-113 to CONF-115: strict heads and lengths, 64-bit
reference counts, checksums of the settings files and index catalogues, names instead of class names in the settings, and an
error for a page that cannot be read. The page checksum has a loop of its own, because the library called a method for each
8 bytes, and the settings file is parsed once for each read. FMT-249 (**M1**, a checksum in every reference) is **open until the timing**, and
removable. The checksums of the older fragments of a page stand once, in the page that follows them, and not in every version of
the parent ([design and counts](FRAGMENT_CHECKSUMS.md)). [What each repairs](FORMAT_FREEZE_AUDIT.md). FMT-227 says where a later release puts a new structure: in a
reference slot of its own in the revision root. Every reader and tool refuses a slot that it does not know.

## Spec

| Requirement / invariant / error case | Test or acceptance check | Result |
| --- | --- | --- |
| No revision loses anything, for four versioning types, restore windows 1, 2, 3 and 8, JSON and XML | `StoredHistoryDifferentialTest`, `StoredXmlHistoryTest`, `WholeFormatHistoryDifferentialTest` | [passes](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost) |
| After a crash at any write or sync the last committed revision is whole and every earlier one unchanged | `StoredHistoryPowerLossTest`, `PowerLossSimulationTest`, `CrashRecoveryInjectionTest` | see [validation](#validation) |
| A value that a narrow form cannot hold exactly is stored otherwise | `ExactOrRefusedTest`, the property tests of each form | passes |
| A damaged or unknown byte is an error, not a shorter answer | `FormatDamageFuzz`, the strict tests of each page kind | 1,700 damaged places, no wrong answer |
| The stored bytes are the specified ones | `GoldenFormatTest`, the two fixture archives | see [validation](#validation) |
| Every form of the format has a row in the corpus inventory (FMT-405) and a stored example that is read back as recorded (FMT-407) | `FrozenStoreCorpusConformanceTest` over 66 stores, four of them new; three rows of main are still open | passes |

## Vision check

| Rule of the vision | Verdict | Evidence from the diff |
| --- | --- | --- |
| The advantages to protect | aligns | A commit still writes one fragment per changed page. `RestoreWindowConformanceTest` holds the number of fragments of a read for every page kind |
| History is the data model | aligns | Every revision of every random history is read back after each later commit, revert and truncate (`StoredHistoryCheck`) |
| Speed is part of correctness | **cannot tell** | No budget was widened. Some operations need more instructions than on main ([list](FORMAT_INTEGRATION.md#what-costs-more-than-on-main)). The time is not measured yet |
| A fast answer is the same answer | aligns | The histories compare each index with the model; an index that cannot hold a value says so and is not used |
| The specification decides behaviour | aligns | Each part has its requirements in `spec/FMT-disk-format.md`, listed above |
| One format, one route | aligns | No reader of the older form, no version branch. `FormatVersionBaselineTest` refuses other versions |
| A library first | aligns | No new process or file. The REST, CLI and MCP modules change only where they name a setting |
| Scope | aligns | Nothing outside the storage engine and its queries. Three faults of main are repaired that belong to no part: a projection in memory answered after a truncate, `getValueNode()` of an XML cursor always threw, and a recovery changed a store that it then refused ([list](FORMAT_INTEGRATION.md#errors-the-joined-tests-found)) |

Contract class: **new-default**.

## Needs the maintainer's decision

Decided already, with their dates, on the condition that nothing gets measurably slower: see
[Decisions of the maintainer](FORMAT_INTEGRATION.md#decisions-of-the-maintainer). Open:

1. **M1, the checksum in every reference** (FMT-249), after the timing. Recommended: keep it. With it none of 900 damaged
   index leaves, overflow pages and older fragments gave a wrong answer, without it 88 did
   ([the runs](FORMAT_FREEZE_AUDIT.md#0-state-of-the-repairs)).
2. **The compact parent pages** (part 7), after the timing. Recommended: keep them if no lane is slower.
3. **Leaves of the aggregate tree of at most 33,024 bytes.** One line, not built in. It ends the larger commits of small
   aggregate trees: a publication of one record stores 16,945 bytes in the store of the change-log kit, 1,877 on main. It
   costs one more read call for a point in an empty cache and 3 % more for all groups
   ([numbers](FORMAT_INTEGRATION.md#small-aggregate-trees)). Recommended: leave it out.
4. **Half a surrogate pair in JSON text**, on main too: today it is stored as `?` without a word. Recommended: refuse it, as
   XML does. The price is a check of every text that is written.
5. **The Dewey ID of a node between two others**, on main too: two siblings can get the same one. Recommended: repair
   `SirixDeweyID.newBetween` before the freeze. The price is none for stores without Dewey IDs; IDs already stored stay as
   they are. This and three more faults are [listed with examples](FORMAT_INTEGRATION.md#found-on-main-as-well).
6. **VER-104, VER-207 and TXN-406**, the three requirements of pull request #1673 that are still `proposed`: node keys
   are allocated once, the history of a node across reverts, and a history copy that carries the last-revert revision.
   VER-208 was decided on 2026-12-24. The code depends on all three. Recommended: accept them.
7. **The evidence manifest of part 5** (7 entries), which the script cannot record on a joined branch
   ([why](FORMAT_INTEGRATION.md#left-for-a-pull-request)).

## Validation

Run on 2026-12-28 and 2026-12-29 on JDK 25, one Gradle task at a time, Error Prone on for all sources and tests.

| Lane | Result |
| --- | --- |
| `:sirix-core:test`, the four lanes `non-index`, `remaining-index`, `hot-property` and `storage` | pass; 13,253 tests in the last |
| Isolated startup, allocation and work budgets of the core | pass: 83 in `zeroAllocationBudgetTest`, 53 in `topTierAllocationBudgetTest`, 60 in `hotLeafNarrowVectorAllocationTest` |
| The *Work budgets* commands of `docs/VERIFICATION.md`, compared with the inventory by `work_budget_selection.py` | pass; every budget of the inventory is selected |
| `:sirix-core:durabilityTest --rerun -Dsirix.crash.run=true` with `durability.py` | 24 tests pass |
| `:sirix-query:test` and its isolated lanes | passes; 6,553 tests, 51 of them skipped |
| `:sirix-rest-api:test` against Keycloak, `offlineTest` | 1,382 and 1,218 tests pass |
| MCP, Kotlin API, CLI, benchmarks, changed-lines plugin | 134, 12, 90, 6 tests and the plugin's pass |
| Script tests (1,587), format of the changelog fragments, documentation index and references, pinned vectors, frozen corpus, private text | pass |
| `spotlessCheck` | passes |
| Traceability | 389 requirements, no defect |
| Changed-source mutation, 16 parts over 117 changed source files | 11,594 runs, no mutant open. The branch adds 126 entries: 122 equivalent, each with its proof, and 4 that an allocation test outside the lane kills, with their evidence |

Tests of main whose **input** had to change, with their assertions as they were: `RestoreWindowConformanceTest`,
`XmlTemporalFunctionsTest` and `XmlValidTimeBoundReaderAllocationBudgetTest` wrote a settings file without its checksum
(CONF-114), and the first also stored node histories that go down, which VER-207 excludes. `RestoreWindowHistories` has the ascending ones.
