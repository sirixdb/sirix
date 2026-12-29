# Compact reference block: a candidate layout for parent pages

A candidate for issue 1395, built so that it can be timed against today's layout before the 1.0
format is frozen. It is **not decided**. If the timing below does not favour it, this change is
dropped and the fixed-width references stay.

- [What changes](#what-changes)
- [Requirements and where they live](#requirements-and-where-they-live)
- [Invariants](#invariants)
- [Counted bytes](#counted-bytes)
- [Timing plan](#timing-plan)
- [Open choices](#open-choices)

## What changes

A page that holds child references stores them in one compact block
([FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block)) instead of one
fixed-width record per child. A head key is stored as its distance to the largest head key of the
page, the older fragments of a child as distances to the entry before them, all in units of eight
bytes and in variable-length integers. A checksum keeps its eight bytes.

What does not change:

- The information. A decoded page holds the same references, with the same keys, checksums of the newest fragments and
  fragment lists. Decoding allocated the same bytes as before when the block was built. Since the
  checksums of older fragments stand in the pages that follow them ([design](FRAGMENT_CHECKSUMS.md)) it
  allocates fewer: a parent of 1,024 children with two fragments each 217,560 → 184,792 bytes, one
  with 31 fragments each 2,060,760 → 1,020,376 (`IndirectPageDecodeAllocationMain`). Writing a block allocates
  nothing ([ReferenceBlockWriteAllocationBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/ReferenceBlockWriteAllocationBudgetTest.java)).
- The read path. A parent is still one page, read once; the keys of all older fragments are known
  as soon as the parent is in memory, so the head and the older fragments are still requested
  together. No page is read that was not read before.
- The write path. A parent is still written whole when one of its children changes.
- Every leaf page, the page frame, the page envelope and its flags.

There is one form. The fixed-width reader is removed, not kept beside the new one
([FMT-404](../spec/FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure)).

## Requirements and where they live

The design note for issue 1395 listed twelve requirements. This table says where each one is
written down and what this change does about it.

| # | Requirement | Written down as | State in this change |
|---|---|---|---|
| R1 | Compact reference block | [FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block) | implemented in [`ReferenceBlock`](../bundles/sirix-core/src/main/java/io/sirix/page/ReferenceBlock.java); [CompactReferenceBlockTest](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockTest.java), [ReferenceBlockWriteAllocationBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/ReferenceBlockWriteAllocationBudgetTest.java) |
| R2 | Strict decoding of the block | [FMT-229](../spec/FMT-disk-format.md#fmt-229--strict-decoding-of-the-reference-block) | implemented; [CompactReferenceBlockStrictTest](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockStrictTest.java). The refusal of a key at or above the page's own offset is not part of it, see [open choices](#open-choices) |
| R3 | Fragment chain rules | [VER-305](../spec/VER-versioning-bitemporal.md#ver-305--fragment-chain-rules) | states existing behaviour; [FragmentChainRulesTest](../bundles/sirix-core/src/test/java/io/sirix/settings/FragmentChainRulesTest.java). Restore windows of one are [VER-307](../spec/VER-versioning-bitemporal.md#ver-307--what-a-restore-window-promises) |
| R4 | Backward references | [TXN-617](../spec/TXN-transactions-durability.md#txn-617--stored-references-point-backward) | states existing behaviour; [BackwardReferenceFileWalkTest](../bundles/sirix-core/src/test/java/io/sirix/format/BackwardReferenceFileWalkTest.java) |
| R5 | Counted bytes of parent pages | [FMT-230](../spec/FMT-disk-format.md#fmt-230--size-of-a-stored-reference-block) | implemented; [ParentPageBytesBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/ParentPageBytesBudgetTest.java), figures [below](#counted-bytes) |
| R6 | A commit writes no unchanged container page | a transaction requirement of pull request 1672 | not part of this change |
| R7 | Heap bound of cached parent pages | [MEM-303](../spec/MEM-memory-pool.md#mem-303--heap-bound-of-cached-parent-pages), open | named, not implemented here, see [open choices](#open-choices) |
| R8 | Owner-link form | [FMT-231](../spec/FMT-disk-format.md#fmt-231--owner-link-form-of-an-indirect-page), open | not implemented; after 1.0 |
| R9 | Owner liveness | [VER-306](../spec/VER-versioning-bitemporal.md#ver-306--owner-liveness), open | not implemented; after 1.0 |
| R10 | Read cost of owner links | [FMT-232](../spec/FMT-disk-format.md#fmt-232--read-cost-of-owner-links), open | not implemented; after 1.0 |
| R11 | A fragment is the page of the revision its chain entry names | a format requirement of pull request 1672 | not part of this change |
| R12 | Timed acceptance of the block | the [timing plan](#timing-plan) below | plan and program are on this branch; the run is not part of it |

## Invariants

The tests of the requirements above use these. I7 and I8 belong to the owner-link form and have no
test.

| | Invariant | Used by |
|---|---|---|
| I1 | Reading the image of a page returns the page: the same keys, checksums of the newest fragments and fragment lists of revisions and keys, for absent children, children without a key, empty lists, 255 fragments and equal revisions. The writer's bytes equal those of a second encoder written from the wire table | FMT-228 |
| I2 | Every one-byte change and every truncation of an image is refused, or decodes to a page whose image is exactly the changed bytes. A damaged reference never becomes an empty subtree | FMT-229 |
| I3 | Every stored key is below the offset of the page that stores it; the fragment keys of one reference fall from entry to entry; their revisions never rise | TXN-617, VER-305 |
| I4 | A fragment list holds at most *w* − 1 entries; none under FULL; at most one under DIFFERENTIAL | VER-305 |
| I5 | After any series of inserts, changes, removals, commits, a revert and a reopen, every revision reads the content a FULL-versioned store of the same series holds | VER-305, VER-301 |
| I6 | The stored bytes of a parent page depend on the keys and checksums of its children and the revisions and keys in their fragment lists and on nothing else | FMT-230 |
| I7 | An owner holds the slot locally; its offset is below the linking page's; it was committed before the linking transaction began | FMT-231, open |
| I8 | After a truncation, a revert, or a failure at any write boundary followed by a reopen, I5 holds and no link points at or above the durable frontier | VER-306, open |

## Counted bytes

A parent with every slot in use takes about two thirds of the fixed-width bytes when few of its
children list older fragments, and about one third when every child lists the 31 of restore
window 32. All figures are bytes, counted by a program; none is an estimate.

| Tree and changes | Versioning, window | Parents per commit | Parent bytes per commit: fixed width | compact | compact / fixed | Largest parent: children, longest list | Its bytes: fixed width | compact | compact / fixed | All bytes of the commit: fixed width | compact |
|---|---|---|---|---|---|---|---|---|---|---|---|
| small (600 objects) | SLIDING_SNAPSHOT, 3 | 3 | 391 | 178 | 45.5 % | 9, 2 | 249 | 98 | 39.3 % | 3,099 | 2,751 |
| small (600 objects) | SLIDING_SNAPSHOT, 8 | 3 | 765 | 275 | 35.9 % | 13, 7 | 445 | 153 | 34.3 % | 2,269 | 1,628 |
| small (600 objects) | SLIDING_SNAPSHOT, 32 | 3 | 2,405 | 736 | 30.6 % | 22, 31 | 1,075 | 338 | 31.4 % | 4,201 | 2,106 |
| small (600 objects) | INCREMENTAL, 3 | 3 | 367 | 171 | 46.5 % | 9, 2 | 225 | 93 | 41.3 % | 12,518 | 12,231 |
| small (600 objects) | INCREMENTAL, 8 | 3 | 717 | 264 | 36.8 % | 13, 5 | 421 | 149 | 35.3 % | 13,204 | 12,626 |
| small (600 objects) | INCREMENTAL, 32 | 3 | 2,069 | 653 | 31.5 % | 22, 6 | 763 | 262 | 34.3 % | 15,660 | 13,895 |
| wide (360,000 objects) | SLIDING_SNAPSHOT, 3 | 7 | 38,039 | 25,353 | 66.6 % | 1,024, 2 | 18,590 | 12,430 | 66.8 % | 45,527 | 32,508 |
| wide (360,000 objects) | SLIDING_SNAPSHOT, 8 | 7 | 38,279 | 25,413 | 66.3 % | 1,024, 7 | 18,650 | 12,445 | 66.7 % | 39,785 | 26,706 |
| wide (360,000 objects) | SLIDING_SNAPSHOT, 32 | 7 | 39,719 | 25,775 | 64.8 % | 1,024, 31 | 19,094 | 12,557 | 65.7 % | 42,056 | 27,673 |
| wide (360,000 objects) | INCREMENTAL, 3 | 7 | 38,015 | 25,346 | 66.6 % | 1,024, 2 | 18,590 | 12,430 | 66.8 % | 56,190 | 43,179 |
| wide (360,000 objects) | INCREMENTAL, 8 | 7 | 38,195 | 25,391 | 66.4 % | 1,024, 7 | 18,650 | 12,445 | 66.7 % | 50,862 | 37,828 |
| wide (360,000 objects) | INCREMENTAL, 32 | 7 | 39,059 | 25,609 | 65.5 % | 1,024, 31 | 19,094 | 12,557 | 65.7 % | 53,103 | 39,199 |
| wide, every leaf (360,000 objects) | SLIDING_SNAPSHOT, 3 | 6 | 88,998 | 42,401 | 47.6 % | 1,024, 2 | 43,142 | 20,573 | 47.6 % | 736,266 | 689,560 |
| wide, every leaf (360,000 objects) | SLIDING_SNAPSHOT, 8 | 6 | 215,598 | 84,596 | 39.2 % | 1,024, 7 | 104,582 | 41,053 | 39.2 % | 842,822 | 711,711 |
| wide, every leaf (360,000 objects) | SLIDING_SNAPSHOT, 32 | 6 | 823,278 | 287,158 | 34.8 % | 1,024, 31 | 399,494 | 139,357 | 34.8 % | 1,456,402 | 920,173 |
| wide, every leaf (360,000 objects) | INCREMENTAL, 3 | 6 | 88,998 | 42,402 | 47.6 % | 1,024, 2 | 43,142 | 20,573 | 47.6 % | 748,124 | 701,419 |
| wide, every leaf (360,000 objects) | INCREMENTAL, 8 | 6 | 215,598 | 84,602 | 39.2 % | 1,024, 7 | 104,582 | 41,053 | 39.2 % | 880,003 | 748,898 |
| wide, every leaf (360,000 objects) | INCREMENTAL, 32 | 6 | 823,278 | 287,158 | 34.8 % | 1,024, 31 | 399,494 | 139,357 | 34.8 % | 1,465,523 | 929,294 |

- *Small* is an array of 600 objects, *wide* one of 360,000, which gives more than 1,024 leaf pages
  and so one indirect page with all 1,024 slots in use. A commit of the first two series changes
  three values and sometimes adds or removes an object; a commit of *every leaf* changes one string
  in every leaf page. Each series has the window plus six commits; the
  per-commit figures are the median of the commits behind the filled window.
- *Parents* are the indirect pages and HOT indirect pages a commit writes. A commit writes the
  parents of two trees of the same shape, the document index and the record-to-revisions index
  (`RevisionRootPage`, slots 0 and 2), so the wide series write two full parents.
- *Largest parent* is the parent of the last commit with the most children; *longest list* is the
  longest fragment list among its children.
- *All bytes of the commit* is every page the commit wrote, of any kind. It shrinks by more than
  the parents do, because the revision root and the index root pages store their references in
  the same block.

What the figures say:

- The full parent whose children all list 31 fragments shrinks from 399,494 to 139,357 bytes, and
  the commit that writes two of them from 1,456,402 to 920,173 bytes.
- The full parent with few lists shrinks from 18,590 to 12,430 bytes. Of those, 8,192 are the
  1,024 checksums, which keep their eight bytes; about four bytes per child remain for its key.
- A small change in a wide tree is mostly parent bytes in either form: at window 3 the commit is
  45,527 bytes fixed-width and 32,508 compact, of which 38,039 and 25,353 are parents. No form that
  writes a parent whole avoids this; the owner-link form (FMT-231) is the one that would.
- In a small tree the parents are a few hundred bytes per commit in either form.

How it was counted:

```bash
./gradlew :sirix-core:test --tests 'io.sirix.budget.ParentPageBytesCountTest' \
  -Dsirix.parentBytes.report=<file>          # on this branch
./gradlew :sirix-core:test --tests 'io.sirix.budget.ParentPageBytesCountTest' \
  -Dsirix.parentBytes.report=<file> -Dsirix.parentBytes.stored=fixed   # on main
```

The run on `main` needs the test and its two helpers, `ParentPageStores` and
`ReferenceBlockImages`, copied into a checkout of `main`; they use nothing the two builds do not
share. Each build reports the form it stores from the stored page images, and the other form computed
from the decoded children of the same pages. The two runs agree: the fixed-width figures that
`main` stores equal the ones computed on this branch in all 18 rows, and the compact figures that
this branch stores differ from the ones computed on `main` by at most 5 bytes, because a key
is an offset, the offsets differ between the two files, and the length of a distance depends on
its value. The table shows the stored figure of each form.

Not counted: stores with DIFFERENTIAL versioning, with block compression, with DeweyIDs, and the
heap a decoded parent takes, which is the same object graph in both forms.

[ParentPageBytesBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/ParentPageBytesBudgetTest.java)
holds the bound in every build: the block of every stored parent is the block of its children, is
within the bound of FMT-230 and is no larger than the fixed-width form.

## Timing plan

Nothing is timed on this branch. The plan is written before the run, as
[CONV-302](../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict) asks.

**What is compared.** The baseline arm is the commit of `main` this branch starts from; the
candidate arm is the head of this branch. Both arms run the same benchmark sources, taken from the
candidate. Each arm builds its own stores, because neither form reads the other's files.

**The stores.** An array of 360,000 small objects, which gives more than 1,024 leaf pages and so
one indirect page with every slot in use, in the document index and in the record-to-revisions
index beside it. SLIDING_SNAPSHOT, restore windows 3 and 32, the default
configuration otherwise (no block compression, `ResourceConfiguration.selectDefaultByteHandler`),
FILE_CHANNEL storage. The window plus six commits, each of which changes a string in every leaf
page, so every child of the full parent lists as many older fragments as the window allows. This is
the case in which the two forms differ most; the [counted bytes](#counted-bytes) give the sizes.

**The cases.** Each at restore windows 3 and 32.

| Case | Benchmark | What it shows |
|---|---|---|
| Cold point read | `ParentPageReadBenchmark.coldOpenPointRead`, one read in a fresh process, the store's files evicted from the operating system's cache before it | the full parent is fetched from the device and decoded: fewer bytes against more decoding work |
| Uncached point read | `ParentPageReadBenchmark.uncachedPointRead`, a warm process whose page caches are emptied before every read | the same path with the device taken out: read from the operating system's cache, and decode |
| Warm point read | `ParentPageReadBenchmark.warmPointRead` | a read through decoded pages. The decoded pages are the same objects in both forms, so no difference is expected; the case guards against an accident |
| Commit | `ParentPageReadBenchmark.commit`, one changed string per commit, on a copy of the store | the full parent is encoded and written |
| Decode, encode | `IndirectPageReadBenchmark.decode` and `encode`, 1,024 references with checksums and 2 or 31 fragments | the work on the page alone, without a store around it |

Allocation is judged exactly for the warm point read and for encode, in one fresh process per arm
with the allocation profiler and no timing. Decode allocates the decoded page, so it has no such
leg: `IndirectPageDecodeAllocationMain` counts its bytes per decode on both arms, and the program
fails if the candidate allocates more. The uncached read and the commit cannot run the 100,000
operations per batch that the allocation leg needs, and are not judged for allocation.

**Not covered, and why.** Small trees: a parent with up to four children differs by tens of bytes,
which is counted and not timed. INCREMENTAL and DIFFERENTIAL: their lists are no longer than
SLIDING_SNAPSHOT's at the same window. MEMORY_MAPPED storage and block compression: not the
default; a run can repeat the plan with them. A read through a HOT index, whose indirect pages use
the same block, without checksums when it was counted: its bytes are checked by the budget test, and no benchmark of
this plan reads through one. Whether an existing HOT benchmark runs unchanged on both arms is not
checked.

**The program.**

```bash
bundles/sirix-benchmarks/scripts/parent-page-timing.sh <baseline SHA> <candidate SHA> <output directory>
```

It builds one benchmark archive per arm, builds the stores, and runs two campaigns, `cold` and
`warm`, each as alternating fresh-process pairs recorded with `bench_ledger.py`
([CONV-303](../spec/CONV-conventions.md#conv-303--results-ledger-and-conditions-record)). It needs
the results ledger named in `SIRIX_BENCH_LEDGER` and an entry for the machine in the
[conditions record](bench/CONDITIONS.md). Both arms run with the same heap, 4 GB unless `HEAP`
says otherwise. The run
length follows the stop rule: at least 10 accepted pairs, then until every judged benchmark's
threshold is at most 3 %, at most 20. A pair is rejected, recorded and replaced when more than 5 %
of the machine's processor time was in use in the two seconds before either of its processes; the
rule looks at the machine, never at a measurement. The output directory has to be on the device
whose cold reads matter, and the machine has to run nothing else.

**The decision rule.** Recommended, for the maintainer to confirm before the run: the compact
block is taken if no judged benchmark of either campaign has the verdict `regression` and both
allocation checks pass. An improvement is not required: the gain is the counted bytes, which are
exact. A cold or uncached point read at window 32 that comes out `unstable` is not judged, and the
decision then waits for a run that judges it. Otherwise the fixed-width form stays and this branch
is dropped.

**What is checked here, and what is not.** The program was started once on this branch at a small
size (20,000 objects, restore window 3, one pair per campaign): both arms built, each built its
stores, the eviction emptied the cache of the store's files, every benchmark ran and was recorded,
and the ledger refused a verdict for a single pair, as it must. No figure of that start is a
result. Not checked: a run at full size, more than one pair, and restore window 32 in the store
benchmarks.

## Open choices

Each with a recommendation. None is decided.

1. **Freeze the compact block or the fixed-width form.** This reopens the decision recorded under
   [FMT-221](../spec/FMT-disk-format.md#fmt-221--reserved-indirect-page-reference-form-flag) to keep the
   fixed-width form for 1.0. *Recommendation:* decide by the [timing plan](#timing-plan) and its
   rule; confirm the rule before the run.
2. **A reader check that a stored key lies below the page that stores it.** The block decoder does
   not know the offset of its page, so a damaged key that is still a legal offset is caught by the
   checksum of the page it names, not by the decoder. *Recommendation:* add the check where the page
   reader knows the offset, as a separate change after the timing; it is the same for both forms.
3. **Checksums for the children of a HOT indirect page and for older fragments.** Both are stored
   ([FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)), and each page read is verified
   once: eight bytes in the block for a HOT child, and eight bytes in the newest fragment, not in the block, for
   an older one ([design](FRAGMENT_CHECKSUMS.md)). The counts on this page were made without them. *Recommendation:* decide by
   the timing of that requirement.
4. **Which pages use the block.** Every page with child references does, the revision root, the
   index and name pages and HOT indirect pages included, so one writer and one reader exist.
   *Recommendation:* keep it so. A second form for small pages would save no measurable bytes and
   add a reader.
5. **The frozen fixtures.** The two store archives were written again by the new writer, and the
   two per-kind page images with references were encoded again by hand; their descriptions say so.
   A fixture that is rewritten whenever the format moves pins the new form, not the old one.
   *Recommendation:* accept for a candidate; if the block is taken, review the regenerated archives
   once more against the wire table before the freeze.
6. **Heap bound of cached parent pages**
   ([MEM-303](../spec/MEM-memory-pool.md#mem-303--heap-bound-of-cached-parent-pages)). It is not the
   same code: the cache counts entries, not bytes (`PageCache`, `DEFAULT_MAX_ENTRIES` 50,000), and a
   decoded parent holds one object per fragment in either form: decoding a parent of 1,024 children
   with 31 fragments each allocates 2,060,760 bytes on both builds. It is not built here, because a
   changed cache in one arm would spoil the paired timing. *Recommendation:* a separate change
   against `main`, before 1.0, whichever form is frozen; until then the timing runs both arms with
   the same heap.
7. **The owner-link form** (FMT-231, FMT-232, VER-306). Not built. *Recommendation:* after 1.0,
   behind the reserved reference-form flag, only if counted bytes at large windows still ask for it
   once the compact block is in.
8. **Requirements that live in pull request 1672.** R6 and R11 of the table above are specified and
   implemented there. *Recommendation:* merge that pull request first; this branch does not depend
   on it and does not conflict with its files by intent, which is not checked by a trial merge.

Found while building this, not changed here, the same in both forms:

- At restore window 1, INCREMENTAL and SLIDING_SNAPSHOT listed one older fragment and a read tripped an
  assertion in `VersioningType.combineRecordPages`. **Repaired** on main (pull request 1682) and here.
- `SerializationType.deserializeBitSet` accepts a presence bitmap with trailing zero bytes, which no
  writer emits, and `deserializeReferencesPage4` reads its count as a signed byte, so the values 128
  to 255 read as an empty page. Both are lenient readings of bytes in front of the block.
  **Repaired** with the join of the parts (`b481b64d1`): both are refused as damage.
