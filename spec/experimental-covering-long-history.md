# Covering history for known JSON identities

A caller can opt in to a local, derived covering index for a set of known JSON
node keys. Retain the supplied order on disk so keys often read together can
share one 4 KiB block. Store a complete list of signed change revisions and
integer values per identity. Negative revisions denote confirmed tombstones.
Use only checked document leaves selected at the actual event revision.
Require a matching document page, node, event and checksum. Any unsupported
event disqualifies the whole list. Never interpret a missing slot as deletion.

The authoritative history index and document remain unchanged. Bind the
projection to a committed resource session, revision and both index roots.
Readers check access on the requested revision and source event. If a reader
cannot use a complete, validated list, read the exact requested snapshot.
This includes reverts, absent or corrupt blocks, a stale tip, closed or partial
updates, unbound keys, overlong lists and an insufficient reader budget.

A refresh may reuse validated event values only on an adjacent commit of the
same lineage. Compare blocks and rewrite just the changed ones. Never publish
partial updates. A fresh reader must start with zero cached block payloads.
Test warm and cold reads, deletion and reinsertion, empty commits, corruption,
cache budgets, cross-session misuse and exact revision selection. Compare to
the previous direct-route reader and indexed native SQLite on identical data.

## Reopen

A caller may explicitly seal a completed file as a read-only snapshot. Never
publish a partial seal. Only open a trusted private file of the expected size.
Verify its source resource incarnation, tip, index roots, ordered keys, revision
metadata across the history, and block checksum table before accepting it.
Read and check each block lazily. Reject wrong generations, differently ordered
identities, torn files and corrupt metadata. A sealed index cannot be refreshed.
Sealing must respect the original file size limit and leave the database intact.

## Acceptance checks

The examples in the guide use a resource with complete node history. The caller
must bind every historical identity it wants to query. This library API does
not infer the history of a field name or find a valid-time interval.

| Requirement | CoveringLongHistoryTest |
| --- | --- |
| Updates, absent keys, deletion, insertion under a new node key, no-op commits, invalid blocks and reverts | coversCompleteHistoriesOnly |
| Ordered identities, reopening after restart, stale tip, size and digest checks | reopenOnlyTheExactHistoryAndKeyOrder |
| Oversized list and independent neighbour | partialHistoryCannotCoverAnOlderValueOrDisplaceItsNeighbour |
| Unsupported values and resource isolation | exactFallbackForTypeChangeAndForeignSession |
| File creation and invalid key lists | validateBeforeCreatingFile |
| One-block cache, page boundaries and interrupted reads | evictionKeepsTheRightKeyAndRevision |

## Packed sealed files

Mutable refresh keeps one independent 4 KiB block for every 30 supplied keys.
Sealing packs whole groups, in order, into as few consecutive 4 KiB blocks as
a greedy pass needs. Never split a group. Use the smallest signed 16-, 32-
or 64-bit width that represents every value in the group exactly. Preserve
signed revision numbers, deletion markers and each complete list. Leave
uncovered slots empty. A lookup needs at most one covering block per group
and no directory I/O after open. Reject an invalid directory, wrong key order,
incomplete seal or damaged input. A damaged payload must use exact reads.
Only publish the new layout after a successful seal. A pre-seal reader must
never interpret packed bytes as a mutable block. Reopening with a budget equal
to the final file length must work even when the mutable file was larger.

| Requirement | CoveringLongHistoryTest |
| --- | --- |
| Packing, exact-size reopen, directory integrity, eviction, stale reader | evictionKeepsTheRightKeyAndRevision |
| Width limits, deletion, sparse ordered keys, same-block reuse | packedWidthsPreserveSignedValuesAndAbsence |
| Reject damaged input without publishing a partial seal | corruptSourceCannotBeSealed |
| Three distinct keys under one field name never inherit values across deletion | sameFieldNameHasThreeSeparateHistories |
