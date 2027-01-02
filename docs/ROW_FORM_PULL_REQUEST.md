# Text of the pull request for the row form (landing 3)

To be copied into the pull request when it is opened, against main after landing 1 (joined format) and landing 2 (storage base). Everything below the line is the text. No pull request has been opened.
Title: `feat: store document pages as rows of shared shapes (page kinds 22 and 23)`

---

## What does this PR do?

A document page of a JSON resource keeps a heap of records today, one for each node, with the links, the name and the value written out each time. Most pages hold records that look alike. This
change stores such a page as rows: the layout of a record, its *shape*, is stored once in a table of the resource, and the page holds columns of values. The cursor, the axes and the scans read
rows where they stand; nothing is unpacked first.

What a caller sees:

- The same answers, the same node keys, the same revisions, the same API. There is no setting.
- Stores are smaller: ClickBench 25 %, JSONBench 33 %, Supply History 1 67 %, without any index left out.
- No axis, no commit and no read but one takes more instructions than on main. A small commit takes 56 to 75 % less, the opening of a page 95 % less.
- A page for which rows do not pay stays in the slotted form of today. The writer decides that page by page from the sizes of both forms, never by the time. What is not the same in two runs is what it is on `main`: salts, and the codec that a thread prefers for slotted bodies (`sirix.codecBakeoff.probeInterval`).

## Related issue

None is named here. Context: the on-disk format of 1.0 is fixed on 10 January, and it lands in three parts. This is the third. `spec/FMT-disk-format.md` has the rules.

## Type of change

- [ ] Bug fix (non-breaking change that fixes an issue)
- [x] New feature (non-breaking change that adds functionality)
- [x] Breaking change (fix or feature that changes existing behavior): stores of earlier development versions are refused, as before each format change until 1.0
- [x] Performance improvement
- [ ] Documentation only

## Spec

| Requirement / invariant / error case | Test or acceptance check | Result |
| --- | --- | --- |
| FMT-260 to FMT-264: bytes of a row page, shapes, body, value classes, words | `RowPageConformanceTest`, `RowPagePropertyTest`, `RowPageReaderPropertyTest`, frozen corpus | pass |
| FMT-265: when a page gets rows | `RowFormChoiceConformanceTest`, `RowsWithoutASharedShapeConformanceTest`, `RowFormWriterPropertyTest` | pass |
| FMT-266, FMT-267: the shape table and its life | `ShapeTablePageConformanceTest`, `ShapeTableHistoryPropertyTest`, `ShapeLoadingConformanceTest`, `ShapeAppenderTest` | pass |
| FMT-268, FMT-249: a damaged or swapped page is refused | `RowPageDamageConformanceTest`, `OwnedRecordPageChecksumConformanceTest`, for the four versioning types | pass |
| FMT-272: pages are read in place | `RowCursorConformanceTest`, `RowLeafConformanceTest`, `RowReadAllocationBudgetTest` | pass |
| FMT-273: no record is lost | `ModelHistoryConformanceTest`, `WholeFormatHistoryDifferentialTest`, with a power loss at every write and sync | pass |
| FMT-278: packed text columns | `RowPagePropertyTest`, corpus file `json-packed-texts` | pass |
| FMT-279: scans read rows | `RowScanValuesConformanceTest`, `RowLanesConformanceTest` | pass |

FMT-269 keeps room for a second layer (Zstandard) and for parents with only what changed. A page that uses it is refused. Neither is in this change.

## Behavior and evidence

- Specification, invariants and error cases: `spec/FMT-disk-format.md`, FMT-260 to FMT-273, FMT-278, FMT-279; [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) says the same in plain words.
- Requirement → executable test / independent oracle: a plain map outside the store is the oracle of all histories; answers of all 60 benchmark queries are compared with main; the frozen corpus has bytes of each form.
- Bug root cause, regression and lesson: 28 write-ups in `docs/postmortems/` and 30 lessons in `docs/lessons.d/`, for faults that were found on the way.
- Adversarial cases and outcomes: damaged bytes at each place of a page, limits of each width, four versioning types with 1, 2, 3 and 8 revisions, spilled pages, rollback, revert, truncation, two writers of shapes at once.
- Changed-code PIT report; individual surviving/uncovered mutation rationale: [Mutation testing](ROW_FORM_BUILD.md#mutation-testing) and `.github/mutation-dispositions.toml`.
- Incomplete evidence (timeouts, missing reports, unavailable checks): **no time has been measured yet.** All numbers are counts of instructions, cache misses, page reads and bytes. The run sheet for the times is [ROW_FORM_RUN_SHEET.md](ROW_FORM_RUN_SHEET.md). SonarCloud has not seen the branch.
- For hot paths: allocation/work budgets and compiled-path evidence: [ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md); no budget was widened.

## Mutation testing

- Changed classes and PIT report/artifact: see the tables in [ROW_FORM_BUILD.md](ROW_FORM_BUILD.md#mutation-testing), by part.
- Resolution of surviving or uncovered mutants under [CONV-103](../spec/CONV-conventions.md#conv-103--specification-before-implementation): each has a behaviour test or an entry. None is open.
- Incomplete evidence (timeouts, missing reports, unsupported scope) and follow-up: the runs were local and in parts, not one report of CI.

## Exploration

- Adversarial, property-based or differential cases beyond the happy path: random histories with a power loss at every write and sync, every revision read completely with empty caches after each commit, stores with every index kind.
- Seeds / reproduction and outcomes: listed with each run in [Proof that nothing is lost](ROW_FORM_BUILD.md#proof-that-nothing-is-lost). `-Dsirix.rowform.histories=N` and `-Dsirix.history.seed=N` give others. No difference was found in the final runs.

## Bug learning (when fixing a bug)

Two of the faults are on main today and are repaired here:

- The roots of two indexes of an old revision were read from the file again by every query ([write-up](postmortems/two-index-roots-were-read-again.md)). `TemporalAggregateCatchUpWorkBudgetTest.repeatedHistoricalPointsReadNoPage` failed before with 64 page reads.
- `ne` over a sequence of mixed numbers ([write-up](postmortems/ne-over-mixed-numbers.md)).

Two faults came with the joined format (pull request 1740) and are repaired here. An insert into an index ended with "structural path is malformed" when a leaf had reached its limit. And a correct insert was refused in a load that flushes while it runs ([write-up](postmortems/a-log-key-of-another-generation.md)). The other write-ups are of faults inside this change. The fail-before runs are not yet recorded in `.github/evidence` ([CONV-308](../spec/CONV-conventions.md#conv-308--mechanical-fail-before-proof)).

## Checklist

- [x] Every commit is signed off (`git commit -s`)
- [ ] `./gradlew build` passes locally (JDK 25): the suites ran module by module, not as one `build`
- [x] Added or updated tests covering the change
- [ ] For behavioral changes to the storage engine: the relevant invariant in [`docs/formal-verification.md`](formal-verification.md) is still upheld (and updated/added if needed): to be checked by the reviewer
- [x] Updated documentation (README / docs) where relevant
- [ ] No unrelated formatting churn (run Spotless / the `pre-commit` hook)

## Vision check

| Rule of the vision | Verdict | Evidence from the diff |
| --- | --- | --- |
| The advantages to protect | aligns | Fragments, windows and node keys are as they were: a changed record of a row page becomes a fragment with that record (`RowFormChoice`, `RowRecords`), under each of the four versioning types |
| History is the data model | aligns | Row pages and slotted pages stand in one chain and one tree; `ModelHistoryConformanceTest` reads every revision after every commit. Old revisions keep their form |
| Speed is part of correctness | aligns in counts, **cannot tell** in time | 288 ratios of reads and axes, one not below main: `ancestor` of a writer on ClickBench, level with it in repeated counts (`docs/ROW_FORM_COUNTS.md`). What is above main is listed under *Notes for reviewers*. Times are outstanding |
| A fast answer is the same answer | aligns | A scan declines what it cannot prove (`RowPredicate`, `RowFieldScan`) and the cursor answers; `RowScanValuesConformanceTest` compares both |
| The specification decides behaviour | aligns | FMT-260 to FMT-273, FMT-278 and FMT-279 with their tests |
| One format, one route | aligns | No setting, no reader of an older store. Two forms of a document page exist, and the writer picks the smaller: FMT-265 decides it, not a user. Unknown flags are refused (FMT-268, FMT-269) |
| A library first | aligns | No new dependency, no thread, no process, no setting |
| Scope | aligns | Storage engine and scans only |

Contract class (exactly one):

- [ ] **restore**
- [x] **new-default** - persisted bytes change for every JSON resource.
- [ ] **opt-in**
- [ ] **cannot-tell**

This needs the maintainer's explicit decision before merge.

## Validation

The last change of product code is `97aaf66fd`, the merge of the joined repairs with FMT-504, FMT-505, FMT-506 and TXN-915. Commands and results are in [Proof that nothing is lost](ROW_FORM_BUILD.md#proof-that-nothing-is-lost) and
[The suites on the final code](ROW_FORM_BUILD.md#the-suites-on-the-final-code).

- Strict build with Error Prone.
- All classes of both modules on the joined state, at `d3988b29e`: 41,471 tests passed. One fault was found and repaired (`52a5f9aec`), five tests were adapted, and seven classes need the options of the build or four processors, and pass with them.
- With that repair, at `ea76f864a`: the classes of the indexes and of the work budgets (6,589 tests), and all 27 lanes with a process of their own (503 tests). None failed.
- On the code of `468fa46f4`: the loss proof again with new seeds, 2,970 tests, and the long run with both forms in one chain, 11,520 histories with 343,084 power losses. No record lost.
- On the code of `97aaf66fd`: all classes of both modules again, 43,749 tests, all 27 lanes with a process of their own, and the other modules; what failed in the parallel run is explained one by one, and none was a fault of the product. The REST tests that need Keycloak did not run.
- On the same code: the long run with seeds 3001 to 3060, 11,520 histories with 337,452 power losses and 45,147 chains of both forms, and the loss proof from seed 993301 on, 3,002 tests. No record lost.
- Loss proof at `d3988b29e` with new seeds, every index kind, four versioning types, power loss at every write and sync: 3,226 tests, no record lost. With the repair 838 of them again, with other seeds.
- Mutation: every mutant of the lines that the last changes touched is killed; the rest is in [Mutation testing](ROW_FORM_BUILD.md#mutation-testing).
- Times are not measured yet: [run sheet](ROW_FORM_RUN_SHEET.md).

## Notes for reviewers

**What costs more than on main**, in instructions unless something else is said:

- Loads of records that share no shape: 1.8 %, for the look at the first 64 records of a page. GitHub events 1.2 %. All other loads that were counted are at or below main.
- The commit alone with `FULL` versioning, if 200 or 5,000 records get a value of another type: 18 to 37 %. Main does this work in the change before it; change and commit together take 0.46 to 0.57 of main.
- The first read after a commit: 43 of 266 counts are above main, most by less than 15 %; two that were repeated seven times by 3 and 5 % in the middle. The JVM checks and links other methods for their first run: warmed up, the worst five are at 0.87 to 0.98 of main. All counts together are at 0.54 ([numbers](ROW_FORM_BUILD.md#what-an-update-costs)).
- A new field name for all 600 records of a store in one commit, `FULL`: 88 bytes (0.09 %) in four commits, for the page that holds the shape (FMT-280).
- ClickBench Q36 warm: 0 to 4 % in counts of its own after 300 runs. Most of it is the question whether a field lies below an array (QRY-208, rule 10), which main does not ask.
- Bytes read by a cold query: 70 to 100 kB more in ClickBench and JSONBench, for the newest page of the shape table. No query reads more pages than main.
- Memory: 64 kB for each resource with pages whose shapes did not pay, about 180 kB for each thread that encodes.

**Decisions that a maintainer could take otherwise**, each with its price in [ROW_FORM_BUILD.md](ROW_FORM_BUILD.md#choices-with-the-price-of-the-other-one):

1. Rows whenever they are not larger, not only when they save a tenth. With the tenth three of eleven data sets are 0.6 to 2.6 % larger, and pages near the limit are made twice.
2. The slotted form counts for at least a quarter of a byte for each record before it is made. A page may become up to 256 bytes larger than its best form; none of the data sets has such a page.
3. The row form is given up after 64 records if no row there has a known shape, and after 256 if fewer than one row in eight has one. The first page after a start has no known shape, so it is made in both forms.
4. A shape is stored once the pages that declined it would have saved its size. It costs 64 kB of memory for each resource that has such pages.
5. No shapes with varying types.
6. Leaves of the temporal aggregates of five chunks, 10,320 bytes, as in pull request 1740, and neighbouring leaves read together (FMT-604, FMT-605). Supply History 1 Q8 reads 69 pages cold on the small store, where main reads 155 and the row form before this change 327. A publication takes 7 % fewer instructions than on main, at a quarter to a third of the bytes.

**Where to start reading:** [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md), then FMT-260 to FMT-265, `RowPage`, `RowPageEncoder`, `RowFormChoice`.

**Follow-ups, not in this change:** the second layer, parents with only what changed, native decimals.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01EZibTuydDWqYyzTQ5EY9Qf
