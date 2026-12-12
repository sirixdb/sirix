# Bug: replacing a deferred region kept its old wire buffer

- Fix / issue: this branch (`fm/sirix-unified-pool-step2`), PR
  [#1578](https://github.com/sirixdb/sirix/pull/1578). The latent defect predates the branch; the
  shared frame budget is what made it observable, because MEM-202 charges a deferred wire buffer as
  non-frame bytes.
- Symptom: a `RegionTable` read with two deferred kinds reported one region too many from `size()`
  and kept charging the replaced kind's wire bytes in `nonFrameRetainedBytes()`. Once every other
  deferred kind had been materialized, `write()` still refused the table with "refusing to serialize
  a region table with 1 deferred region(s)", so a page whose region was overwritten before its first
  lazy read could not be serialized at all.
- Trigger: read a table with a kind in the defer mask, then install a payload for that kind —
  `set`/`setSegment` — before anything calls `payload(kind)`. No concurrency and no special data are
  needed; the column-scan read path defers numeric and string kinds by default, and the mutation path
  installs into those same kinds.
- Root cause: the broken invariant is that a region kind has exactly one representation, so exactly
  one owner to count and release. A kind's bytes live either in `payloads[kind]` or in
  `deferredWire[kind]`, and only two of the three transitions released the superseded one: explicit
  invalidation (`setSegment(kind, null)`) and lazy decoding (`materializeDeferred`) each called
  `clearDeferred`, while an ordinary install of a new payload did not. That left both slots occupied
  for one kind, which `liveCount + deferredCount` counts twice and `deferredWireBytes` keeps charging
  — and a deferred count that can no longer reach zero is exactly what `write()` refuses on.
- Why tests missed it: the existing tests covered the two transitions that did release the buffer —
  invalidating a deferred kind, materializing a deferred kind — and replacement only of
  already-materialized payloads. None replaced a *still-deferred* payload, which is the one
  transition that was missing its release, and none serialized a table afterwards.
- Regression test: `RegionTableTest.replacingDeferredRegionsReleasesTheirWireBytesAndPreservesBothFrameClasses`
  (`./gradlew :sirix-core:test --tests 'io.sirix.page.pax.RegionTableTest'`). With the release
  restored to the pre-fix shape — guarded on `payload == null`, plus the explicit post-install clear
  in `materializeDeferred` — it is the only test in that class that fails, on the charge the replaced
  kind keeps: `expected: <19> but was: <38>`. With the fix it passes, as does
  `RegionTableInstallAllocationTest.replacingDeferredWireWithANativeSegmentAllocatesNothing`, which
  also fails pre-fix because the replaced table still reports two regions.
- Lesson: release the superseded representation where every transition passes, not in each
  transition that happens to be under test; see [LESSONS.md](../LESSONS.md).
