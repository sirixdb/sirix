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

- The information. A decoded page holds the same references, with the same keys, checksums and
  fragment lists. Nothing that reads a decoded page changes.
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
| R1 | Compact reference block | [FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block) | specified; implementation follows on this branch |
| R2 | Strict decoding of the block | [FMT-229](../spec/FMT-disk-format.md#fmt-229--strict-decoding-of-the-reference-block) | specified; implementation follows. The refusal of a key at or above the page's own offset is not part of it, see [open choices](#open-choices) |
| R3 | Fragment chain rules | [VER-305](../spec/VER-versioning-bitemporal.md#ver-305--fragment-chain-rules) | specified; states existing behaviour, test follows |
| R4 | Backward references | [TXN-617](../spec/TXN-transactions-durability.md#txn-617--stored-references-point-backward) | specified; states existing behaviour, test follows |
| R5 | Counted bytes of parent pages | [FMT-230](../spec/FMT-disk-format.md#fmt-230--size-of-a-stored-reference-block) | specified; test follows |
| R6 | A commit writes no unchanged container page | a transaction requirement of pull request 1672 | not part of this change |
| R7 | Heap bound of cached parent pages | [MEM-303](../spec/MEM-memory-pool.md#mem-303--heap-bound-of-cached-parent-pages), open | named, not implemented here, see [open choices](#open-choices) |
| R8 | Owner-link form | [FMT-231](../spec/FMT-disk-format.md#fmt-231--owner-link-form-of-an-indirect-page), open | not implemented; after 1.0 |
| R9 | Owner liveness | [VER-306](../spec/VER-versioning-bitemporal.md#ver-306--owner-liveness), open | not implemented; after 1.0 |
| R10 | Read cost of owner links | [FMT-232](../spec/FMT-disk-format.md#fmt-232--read-cost-of-owner-links), open | not implemented; after 1.0 |
| R11 | A fragment is the page of the revision its chain entry names | a format requirement of pull request 1672 | not part of this change |
| R12 | Timed acceptance of the block | the [timing plan](#timing-plan) below | plan and program follow on this branch; the run is not part of it |

## Invariants

The tests of the requirements above use these. I7 and I8 belong to the owner-link form and have no
test.

| | Invariant | Used by |
|---|---|---|
| I1 | Reading the image of a page returns the page: the same keys, checksums and fragment lists, for absent children, children without a key, empty lists, 255 fragments and equal revisions. The writer's bytes equal those of a second encoder written from the wire table | FMT-228 |
| I2 | Every one-byte change and every truncation of an image is refused, or decodes to a page whose image is exactly the changed bytes. A damaged reference never becomes an empty subtree | FMT-229 |
| I3 | Every stored key is below the offset of the page that stores it; the fragment keys of one reference fall from entry to entry; their revisions never rise | TXN-617, VER-305 |
| I4 | A fragment list holds at most *w* − 1 entries; none under FULL; at most one under DIFFERENTIAL | VER-305 |
| I5 | After any series of inserts, changes, removals, commits, a revert and a reopen, every revision reads the content a FULL-versioned store of the same series holds | VER-305, VER-301 |
| I6 | The stored bytes of a parent page depend on the keys, checksums and fragment lists of its children and on nothing else | FMT-230 |
| I7 | An owner holds the slot locally; its offset is below the linking page's; it was committed before the linking transaction began | FMT-231, open |
| I8 | After a truncation, a revert, or a failure at any write boundary followed by a reopen, I5 holds and no link points at or above the durable frontier | VER-306, open |

## Counted bytes

Filled in by a later commit of this branch, once the block is implemented: bytes of parent pages
per commit and of one full parent, at restore windows 3, 8 and 32, on a small and on a wide tree,
against `main`.

## Timing plan

Filled in by a later commit of this branch: the cases a paired cold and warm timing has to cover,
and the program that runs it. Nothing is timed on this branch.

## Open choices

Filled in by a later commit of this branch.
