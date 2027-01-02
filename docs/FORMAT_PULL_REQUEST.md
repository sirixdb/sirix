# Pull request text: the 1.0 on-disk format

The text for the pull request of this branch, in the order of the template. How the parts were joined, every count
and the ways to take a part out are in [FORMAT_INTEGRATION.md](FORMAT_INTEGRATION.md).

## What does this PR do?

It joins seven parts of the 1.0 on-disk format and the repairs of the [format audit](FORMAT_FREEZE_AUDIT.md) on
current main. A store takes about half of the bytes, a commit writes fewer, and a damaged page is reported instead of
read as a shorter answer. There is one format: a store written before is refused with a message, and nothing reads or
converts it.

| Bytes | Main | This branch |
| --- | ---: | ---: |
| SH1 with 100,000 contracts, files | 465.3 MB | 255.6 MB |
| 100,000 orders with three indexes, all pages | 103.9 MB | 55.5 MB |
| One commit of 1 order | 398,804 | 381,137 |
| One commit of 200 orders | 1,617,359 | 963,014 |
| One commit of 5,000 orders | 5,381,847 | 2,912,409 |

[By page kind](FORMAT_INTEGRATION.md#bytes).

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

Every part is of contract class **new-default**: it changes persisted bytes that every user gets.

| # | Part | Requirements | What is stored | Design and costs |
| ---: | --- | --- | --- | --- |
| 1 | A commit stores no index page that did not change | TXN-313 | Main has this since #1692; the branch adds the limit of a leaf in front of it | |
| 2 | Change log as columns and flag blocks | FMT-237 to FMT-239 | One column per field and a block of flags; leaves shrink to about a quarter | [CHANGE_LOG_ENCODING](CHANGE_LOG_ENCODING.md) |
| 3 | Integer forms of projection columns | FMT-240 | The narrowest of a few forms; a value a form cannot hold exactly takes the ordinary one | [PROJECTION_INTEGER_FORMS](PROJECTION_INTEGER_FORMS.md) |
| 4 | Temporal aggregates in narrow columns | FMT-601 to FMT-605 | Sums, counts and extrema in the width they need; leaves shrink to about a fifth | [TEMPORAL_AGGREGATE_BYTES](TEMPORAL_AGGREGATE_BYTES.md) |
| 5 | Node history | FMT-241 to FMT-244, VER-104, VER-207, VER-208, TXN-406 | A page kind of its own with lists of gaps; nodes that change together share a list. History, temporal axes and the history copy are right after a revert | [NODE_HISTORY_LAYOUT_STUDY](NODE_HISTORY_LAYOUT_STUDY.md) |
| 6 | Index leaves in sections | FMT-233 to FMT-236 | Keys, lengths and values in sections; a stored leaf is searched in this form | [HOT_LEAF_SECTIONS](HOT_LEAF_SECTIONS.md) |
| 7 | Compact parent pages | FMT-228 to FMT-232, VER-305, VER-306, TXN-619 | The references of a parent in one block with a common base. **Open until the timing**, removable | [COMPACT_REFERENCE_BLOCK](COMPACT_REFERENCE_BLOCK.md) |
| 8 | Repairs of the format audit | FMT-102, FMT-224, FMT-227, FMT-245 to FMT-249, FMT-305, FMT-502, FMT-503, CONF-113 to CONF-115 | Strict heads and lengths, 64-bit reference counts, checksums of the settings files and index catalogues, names instead of class names in the settings, an error for a page that cannot be read. FMT-249 (**M1**, a checksum in every reference) is **open until the timing**, removable | [FORMAT_FREEZE_AUDIT](FORMAT_FREEZE_AUDIT.md) |

## What costs more than on main

Instructions per operation, counted on 2026-12-30 with processor counters against main `d2b4de4c8`, in the thread
that calls (commits also over all threads of the program). The elapsed times of the paired timing of
`format-integration-timing.sh` are in the pull request; the two that are above main are named
[below](#decisions-of-the-project-owner).

| Operation on 100,000 orders | First revision | Last revision |
| --- | ---: | ---: |
| Point read of a text | +6.3 % | +1.9 % |
| Point read of a number | +0.8 % | +2.2 % |
| Point read of an absent number | 0.0 % | +0.4 % |
| Range of 1,000 records | −3.0 % | −0.5 % |
| Scan of a value index | +1.7 % | −3.3 % |
| Commit of 1 record, of 200 records | −13.2 %, −3.0 % | |

A text key lies in packed sections, and the search joins two runs of bits for each word. Single operations on one
leaf, the change log, the aggregates and the stored bytes that grew are
[listed](FORMAT_INTEGRATION.md#what-costs-more-than-on-main); nothing on that list allocates more than on main but two
rare operations of the change log.

Known and not repaired here: the consolidation of index leaves, which runs every 4,096 puts of one writer, does not
ask the leaf limit of the change log and of the aggregate trees. It can join two leaves above the limit, and the next
insert splits them again. No answer changes; the repair comes with the storage base.

## Proof that nothing is lost

`io.sirix.durability` writes random JSON and XML histories (insert, update, delete, move, roll back, revert, truncate)
and after every commit reads every revision back with empty caches, by the cursor, by key and through each declared
index, against a model outside the store: four versioning types, restore windows 1, 2, 3 and 8. `StoredHistoryPowerLossTest`
cuts the power at every write and sync of a commit. `FormatDamageFuzz` flips one bit of one place.
[Runs and seeds](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost).

## Spec

| Requirement / invariant / error case | Test or acceptance check | Result |
| --- | --- | --- |
| No revision loses anything, for four versioning types, restore windows 1, 2, 3 and 8, JSON and XML | `StoredHistoryDifferentialTest`, `StoredXmlHistoryTest`, `WholeFormatHistoryDifferentialTest` | [passes](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost) |
| After a crash at any write or sync the last committed revision is whole and every earlier one unchanged | `StoredHistoryPowerLossTest`, `PowerLossSimulationTest`, `CrashRecoveryInjectionTest` | see [validation](#validation) |
| A value that a narrow form cannot hold exactly is stored otherwise | `ExactOrRefusedTest`, the property tests of each form | passes |
| A damaged or unknown byte is an error, not a shorter answer | `FormatDamageFuzz`, the strict tests of each page kind | 1,700 damaged places, no wrong answer |
| The stored bytes are the specified ones | `GoldenFormatTest`, the two fixture archives | see [validation](#validation) |
| Every form of the format has a row in the corpus inventory (FMT-405) and a stored example that is read back as recorded (FMT-407) | `FrozenStoreCorpusConformanceTest` over 66 stores, four of them new; three rows of main are still open | passes |
| A read of a stored leaf probes no more than before (FMT-236) | `HOTLookupShapeWorkBudgetTest`, the HOT work and allocation budgets, unchanged bounds | passes |

## Vision check

| Rule of the vision | Verdict | Evidence from the diff |
| --- | --- | --- |
| The advantages to protect | aligns | A commit still writes one fragment per changed page. `RestoreWindowConformanceTest` holds the number of fragments of a read for every page kind |
| History is the data model | aligns | Every revision of every random history is read back after each later commit, revert and truncate (`StoredHistoryCheck`) |
| Speed is part of correctness | **cannot tell** | No budget was widened. Commits, ranges and scans of the last revision take fewer instructions than on main, point reads up to 6.3 % more ([list](#what-costs-more-than-on-main)). The time is not measured yet |
| A fast answer is the same answer | aligns | The histories compare each index with the model; an index that cannot hold a value says so and is not used |
| The specification decides behaviour | aligns | Each part has its requirements in `spec/FMT-disk-format.md`, listed above |
| One format, one route | aligns | No reader of the older form, no version branch. `FormatVersionBaselineTest` refuses other versions |
| A library first | aligns | No new process or file. The REST, CLI and MCP modules change only where they name a setting |
| Scope | aligns | Nothing outside the storage engine and its queries. Faults of main that belong to no part are repaired where a joined test met them ([list](FORMAT_INTEGRATION.md#errors-the-joined-tests-found)) |

Contract class: **new-default**.

## Decisions of the project owner

Decided with their dates, on the condition that nothing gets measurably slower: the choices of the index
leaves (2026-12-26 and 2026-12-27), packed node histories and joined lists (2026-12-26), the error for a page that
cannot be read (2026-12-26); see [Decisions of the maintainer](FORMAT_INTEGRATION.md#decisions-of-the-maintainer).

**Decided on 2027-01-01:** this pull request is merged as it is, with the checksum in every reference as an
XXH3-64 in eight bytes (M1, FMT-249) and with the compact parent pages (part 7), once the warm reads have passed and
GitHub is green. Two things are slower than on main and are accepted until the next step:

1. **The first 40 to 100 commits of a process.** A commit of one record takes 12.6 % more in commits 1 to 40 and is
   level from commit 41 on (−1.1 % in commits 41 to 100, +0.8 % in commits 601 to 800). The first 100 commits of the
   aggregate kit take 4.2 to 5.8 % more, commits 1,001 to 2,000 take 1.9 % less. A commit of one record of the
   index-leaf kit takes 8.0 % more in commits 21 to 40. It is about a tenth of a second, once in the life of a process.
2. **A cold read in a process that has just started.** One aggregate value over many deltas, read with an evicted
   page cache in reads 11 to 30 of a new process, takes 1.73 ms where main takes 1.47 ms (+15.9 %, and +12.5 % in a
   second run of 20 pairs); the twelve other cold reads of that kit are level within their noise or up to 58 % faster.

Both have one cause, which was counted and not guessed: the checksum of a page is computed by a loop in Java, which
is fast only after the last compiler tier has seen it. In reads 11 to 30 of a new process the checksums of the 17
pages of that read take 255,710 instructions of 2.64 million; once compiled they take 40,727.

**The next step, decided on the same day, before 10 January:** every page checksum becomes a CRC32C in four bytes
(hash form 4): HOT children, older fragments and the heads of record pages, one form in a block. The JVM computes it
with the instructions of the processor from the first call (21,484 instructions for the same read, counted with an
experiment), and a reference takes four bytes fewer. It is a change of stored bytes and comes as a pull request of its
own on top of the storage base, where the remaining cold parts are timed once. No other cold part was timed on this
pull request.

Still open:

1. **Two changes of the aggregates after the 12 choices accepted on 2026-12-25**, both made for the requirement of
   2026-12-30 that the compact form be as fast as it can be. A part now states its widths as octets and the lengths of
   its numbers as half bytes at fixed places (FMT-601), which took 5 to 11 % of the instructions off four reads. And a
   leaf of the aggregate tree splits at 10,320 bytes of slots, five full chunks (FMT-604), a rule of the writer and no
   change of the format: with no limit a publication of one record took up to 37 % more instructions than on main, with
   five chunks it takes 1.6 to 15.0 % fewer
   ([numbers](FORMAT_INTEGRATION.md#small-aggregate-trees)).
2. **VER-104, VER-207 and TXN-406**, the three requirements of pull request #1673 that are still `proposed`: node keys
   are allocated once, the history of a node across reverts, and a history copy that carries the last-revert revision.
   VER-208 was decided on 2026-12-24. The code depends on all three.
3. **Two faults of main that the random histories found** and that no part touches: half a surrogate pair in JSON text
   is stored as `?`, and two siblings can get the same Dewey ID
   ([examples and repairs](FORMAT_INTEGRATION.md#found-on-main-as-well)). That pull request did not repair them; the
   [joined repairs](JOINED_REPAIRS.md) do.

## Validation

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
| `spotlessCheck`, Error Prone on all sources and tests | pass |
| Traceability | 400 requirements, no defect |
| Changed-source mutation, 16 parts over 117 changed source files | 11,594 runs, no mutant open. The branch adds 126 entries: 122 equivalent, each with its proof, and 4 that an allocation test outside the lane kills, with their evidence |

The whole suites ran on 2026-12-28 and 2026-12-29 on JDK 25, one Gradle task at a time. After that came the merges
of main through #1731, pull request #1673 with its repairs, and three repairs of reads; the suites that those touch,
the loss proof and the mutation run over the changed classes ran again on 2026-12-30.

Tests of main whose **input** had to change, with their assertions as they were: `RestoreWindowConformanceTest`,
`XmlTemporalFunctionsTest` and `XmlValidTimeBoundReaderAllocationBudgetTest` wrote a settings file without its checksum
(CONF-114), and the first also stored node histories that go down, which VER-207 excludes. `HOTReaderEvictionProgressTest`
evicted its leaf in a comparison that a point lookup no longer makes; it does so at the next read of the same entry.
