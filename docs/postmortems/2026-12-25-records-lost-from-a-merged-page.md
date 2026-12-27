# Bug: records disappeared from a page that was written from several fragments

- Fix / issue: no issue. Requirement:
  [VER-301](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
- Symptom: records that no transaction had touched were missing from a new revision, without an error.
  In one page of 1,000 values, 299 were gone at revision 5 under `SLIDING_SNAPSHOT` with a window of 2,
  and 262 at revision 6 under `DIFFERENTIAL` with a window of 2. The default configuration
  (`SLIDING_SNAPSHOT`, window 3, no string compression) is affected. `FULL` and a window of 1 are not.
- Trigger: small values on one page, rewritten a part at a time with values of several hundred bytes,
  until the page's fragments together need more than its largest size of 256 KiB. With
  `StringCompressionType.FSST` one string is enough: longer than a record in a page may be, but
  compressed to fit.
- Root cause: combining fragments moves a record that has no room into an overflow page, and the
  combined page then holds only a reference to it. A page written under `DIFFERENTIAL`, `INCREMENTAL`
  or `SLIDING_SNAPSHOT` does not copy the records it has to keep at once. It marks their slots and
  copies them from the combined page when it is written. `KeyValueLeafPage.copySlotFromPage` looked
  for a slot or for the image beside the page, found neither, and returned. The reference stayed
  behind in the combined page, which is discarded. The page written ahead of a commit had a check for
  this and failed instead, with "Async commit failed".
- Why tests missed it: overflow records were tested with values that are too large from the start.
  Those are written as overflow records and copied together with their page. No test let records leave
  a page during a merge and then wrote that page again. The tests with a diff log could not see it
  either: computing the diffs copies each record of a touched page into the page being written.
- Regression test: `recordsThatOutgrowTheirPageTogetherAreKept` and
  `stringsThatFitOnlyWhileCompressedAreKept` in `RestoreWindowConformanceTest`:
  `./gradlew :sirix-core:test --tests '*RestoreWindowConformanceTest'`. Each runs all versioning types,
  windows 1 to 3, with and without compression, and with and without a flush before the commit, on two
  pages. `SlotCopyRefusalTest` covers the copy itself.
  `RestoreWindowPropertyTest` now draws long compressible strings for every window. The evidence
  manifest [restore-window-of-one.json](../../.github/evidence/restore-window-of-one.json) records the
  failure before the change.
- Lesson: see [Lessons](../LESSONS.md). When a record can be stored in several forms, a copy handles
  each of them or fails.

## The change

The copy takes over the reference when the source holds nothing else for the slot. If the source does
not hold the record at all, the copy fails and the page is not written. The new page names
the same overflow page, so the value is written once. No stored form is new: a record held by a
reference alone is what a large value has always been. A page whose records all fit does not
reach the changed code.

## Resources written before the change

A lost record cannot be recognised in the page that lacks it: its slot looks like one that was never
used. The revisions before the loss are not damaged and still hold the value. A resource that may be
affected can be compared with its earlier revisions, or created again from its source.

What such a resource allows, tried with two resources of 2,000 values that had lost 351 and 656 of them:

- Every other node can be read, and changed on any page, the neighbours of a lost one included. New
  nodes can be added. The first commit after the loss used up all memory at first. That had its own cause
  ([write-up](2026-12-25-update-log-of-a-damaged-array.md)).
- These fail with an error that names the missing node, and change nothing: writing out the whole
  revision, removing a neighbour of a lost node, and removing the element that contains it.
- `revertTo` with the last revision before the loss, and a commit, bring every record back in a new
  revision. Changes made since then are not in it.

A page that has to keep a record found nowhere is not written: the commit fails with "Page N does not
hold a record in slot M". A resource damaged earlier does not cause this, because a page is asked to keep
only the records its predecessor holds. No history has caused it.
