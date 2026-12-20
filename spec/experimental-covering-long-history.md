# Versioned integer values in node history

A resource may opt in at creation with `storeIntegerHistory(true)` when
`storeNodeHistory` is enabled. Omitting the setting keeps the existing
settings and record encoding. Older readers must reject the new resource
setting. A resource with the option enabled may contain ordinary revision
lists and lists with integer values. No additional storage file is created.

For a supported JSON object member, the existing RECORD_TO_REVISIONS entry
holds one ordered list of revisions with a corresponding integer for each
change and an explicit terminal deletion flag. Record the change in the same
writer and transaction intent log as the document. The committed revision
root selects both trees. Rollback must discard both edits. A reader opened
before a later commit must never see that commit. Reopening an old revision
must recover its own list, including any earlier value of a deleted key.

Preserve repeated revisions for multiple edits within a transaction. The
last edit determines the visible value. Reusing the field name allocates
a new ID and never joins its history to the earlier ID. Zero and every
signed long are values. Deletion is distinct from absence before creation.
An unsupported update or a list over 256 events must use a plain list.
Missing, plain, reverted or pruned history must use the exact requested
snapshot where accessible. A read cannot exceed its pin or bypass pruning.
Construction with a closed pin, a writer or a negative cache budget throws
`IllegalArgumentException`. A lookup with a negative key, a negative revision
or a revision beyond the pin throws `IllegalArgumentException`. Calling
`prepare` or `tryRead` after closing the pin throws `IllegalStateException`.
Calling `value()` before the first successful lookup, after an unsuccessful
lookup or after clearing values throws `IllegalStateException`.

## Record encoding

Node kind 35 retains its compression boolean and signed 32-bit count.
A negative count denotes a covered list and is valid only on opted-in
resources with the compression flag clear. Its magnitude is the event
count, from 1 through 256. The next byte has the value width in its low
nibble (2, 4 or 8), bit 4 for unsigned 16-bit revisions (otherwise signed
32-bit), and bit 5 for terminal deletion. Other bits are reserved and zero.
Ordered positive revisions and signed values are interleaved. Each fits
its chosen width without truncation. A deleted entry has a zero payload.
Reject inconsistent flags, bounds, order and invalid deletion payloads.

## Acceptance checks

Check commit, rollback, old pins, reopen, multiple changes, actual deletion,
new IDs, signed boundaries, no-op commits, reverts, plain and disabled
history, access limits and cache budgets against document reads. Exercise
all four versioning policies and both file backends. Check that the normal
node-history API preserves its revision numbers. Compare physical database
growth and cold and warm lookup cost using the same workload as SQLite.

## Optional preparation for repeated point reads

On sliding snapshots a reader may prepare a pin-local directory of fragment
owners for known keys. Resolve the first definition from the pinned chain,
including unsupported slots. Check each predecessor against its own revision
root. Verify its checksum, index, logical page, revision, slot and node key.
Use normal index lookup if the route cannot be verified. No directory or
decoded value may outlive or be transferred to another pin. Clearing decoded
values must leave the reader able to reload the same histories.

Preparation may retain each covered node's first change revision to rule out
queries before its creation and a bounded frame size hint for reading a
fragment in one request. These are pin-local metadata. A frame hint only
sizes the initial read. Validate the actual length, checksum and identity
on every load. Never use a later node's birth to infer an older node's death.

## Observable contract for independent testing

These cases can be evaluated from the sequence of edits alone. A test
can keep a complete map from node IDs to prices after each commit.
A rollback discards the working map and a no-op commit repeats the last
map. No Sirix read, page location, history list or serialization routine
is needed to determine an expected price.

| ID | Required observation |
| --- | --- |
| IH-1 | For every committed revision at or before the read pin, a known ID returns the exact signed integer in the corresponding map. A missing ID returns false and invalidates the previous result. |
| IH-2 | Only the final state of a transaction is visible. Repeated edits, a no-op commit, rollback, removal of a containing object and adding a field again must all follow the committed maps. A new field has a distinct ID. |
| IH-3 | An older pin keeps its answers during later commits and refuses a request past its revision. Reopening the database recovers the same answers. |
| IH-4 | Key order, repetition, optional preparation, clearing the cache, query order and cache size cannot change an answer. |
| IH-5 | A pruned revision cannot be read. An accessible later revision still returns its own value even if the last edit was pruned. |
| IH-6 | A disabled option, an unsupported value or exhausting the per-ID event limit must preserve the observable result of reading the requested document. |

## Verification

| Invariant | Regression test |
| --- | --- |
| The document and index share commit, rollback, storage files and snapshot boundaries | `CoveringLongHistoryTest.versionedWithDocument` |
| Prepared keys on the same logical page can belong to different fragments | `CoveringLongHistoryTest.preparedKeysUseTheirOwnFragmentsAndPin` |
| A decimal update and disabled coverage preserve exact reads | `CoveringLongHistoryTest.exactWhenUncovered` |
| Pruning an event cannot bypass access checks or hide a later retained value | `SparseRevisionHistoryTest.coveredHistoryRespectsPrunedEventsAndRetainedSnapshots` |
| Record bytes, widths, invalid input and the event limit | `IntegerHistoryEncodingTest` |

See the [price example and measurements](../docs/COVERING_LONG_HISTORY.md)
for workload details and the cost of preparation.

## Prepared fragment reads

- IH-7. Preparation must group keys by logical page, including the last
  allocated ID. Two keys with the same slot number on different pages
  must return their own histories. An unchanged field may be in an older
  fragment. A non-durable reference or an unverified predecessor cannot
  supply a direct route. A fragment may be older than the pin.
- IH-8. A verified inline record leaf may be decoded into scratch and
  only the selected history materialized. Verify the persisted checksum
  before decoding. A byte change after preparation must raise corruption.
  The page kind, index, logical page derived from the key, revision,
  occupied slot, record framing and kind must match. Reject malformed
  headers, directories and encoded bodies. Decline unsupported layouts
  and use the standard read path. No decoded bytes escape scratch.
- IH-9. Direct routing requires checksums. A resource with verification
  disabled uses the regular lookup. Both routes preserve ordinary node
  history for every insertion position, update and removal, including
  removal of an ancestor. The option never changes string history.
- IH-10. An ordinary revision list is byte-compatible when coverage is
  disabled. A duplicate, wrongly typed or contradictory integer-history
  option must be rejected when the resource is opened.

A prepared route starts in the data region after the two beacon slots.
Preparation must not read reserved addresses or writer spill files. Each
older fragment must precede its successor in revision and file position.
Reject an impossible link before loading another revision root. A bootstrap
leaf (revision zero) cannot own a committed change and must not be probed
for slots. Validate the heap bound before borrowing decode memory. Every
successful or failed single-record decode must return its scratch buffers.

## IH-11. Distinguish a confirmed deletion from an unknown result

After a failed point lookup, `deletionConfirmed()` is true exactly when
the reader established from a covered list that this ID's terminal
deletion is visible at the requested revision. This includes the commit
that deleted the node and subsequent accessible revisions. Reading an
earlier revision of the same ID still returns the earlier value. A later
ID reusing the name is independent.

Before the first lookup, after clearing values, after an error and after
a successful lookup the result is false. It is also false before creation,
for unknown IDs and for exact document fallback, including plain histories.
The signal must work with zero retention and with cached histories, with
and without preparation. It never relaxes revision access checks.

A client that knows a set of IDs represent successive, non-overlapping
lifetimes can try them newest first and stop on a value or a confirmed
deletion. Absence before creation must continue the search. Sirix must
never assume a relationship between IDs or retain an extra deletion index.
