# Bug: one-byte projection keys still packed and read slower

- Fix / issue: FMT-217 writer policy on the S1 leaf-codec branch (paired leaf gate rerun of
  2026-11-28 against main `5adaf24d8`).
- Symptom: the paired leaf gate reported three losses for the one-byte-key projection cohort, over
  eight alternating fork pairs and both slot contents: warm cached key lookup 56 ns -> 78-80 ns,
  warm value reference 70 ns -> 105-107 ns, cold full materialization 1.4-1.6 µs -> 2.9-3.2 µs.
  The eight-byte cohort was at parity, and both projection-image selectors were faster. The
  maintainer's acceptance order is reads first, then a store smaller than today, so any lower bound
  above 1 is a loss.
- Trigger: a projection leaf of 128 one-byte keys whose 128-byte values are all equal
  (`HOTLeafCodecBenchmark`, `keyBytes=1`, `ZERO` or `REPEATED`). Value sharing makes the packed
  candidate far smaller, so the writer packs it.
- Root cause: the 2026-11-20 correction ([packed HOT leaf reads](2026-11-20-packed-hot-leaf-read-cost.md))
  moved only keys of exactly eight bytes including the common prefix into mode zero. A cached packed
  leaf keeps its packed body and answers lookups and value references through the packed search,
  which decodes widths, group prefixes and aliases per probe. For word-sized keys the ordinary
  slot reader is cheaper, and so is mode zero's cold validation. The rule named one key length where
  the read cost depends on the key being word-sized at all. Every other short projection key
  (one to seven bytes) kept paying the packed read path. Production projection slot keys are
  eight-byte longs, so the stores the plan measured were unaffected; the loss is the policy's,
  for any writer of shorter projection keys.
- Why tests missed it: the scored gate of 2026-11-21 ran `keyBytes=8` only, the cohort the earlier
  correction had already moved to mode zero. The postmortem above ended with "this eligibility
  change needs a new paired measurement"; the measurement that ran covered no packed projection leaf.
  Writer tests used one-byte projection keys to reach packed paths and so pinned the packed choice
  for the very cohort that lost.
- Regression test: `HOTLeafBodyEncodingTest#projectionKeysOfAtMostOneWordStayInModeZeroDespiteSharedValues`
  fails before the fix (the one-byte frame carried the body-mode flag) and passes after (mode zero
  for one- and eight-byte keys, packed once one key has nine bytes).
  `#theCommonPrefixCountsTowardsTheOneWordProjectionKey` pins the boundary with the common prefix:
  seven prefix bytes plus one stay in mode zero, plus two may pack. `#preparedOneByteModeZeroImagesSelectThroughAccountedLanes`
  shows that a cached mode-zero image of uniform one-byte keys gets the same key and range lanes as an
  eight-byte one, so the projection selector keeps its gain. Run
  `./gradlew :sirix-core:test --tests io.sirix.page.HOTLeafBodyEncodingTest`.
  Tests that need packed projection frames now use nine-byte keys or a PATH frame relabelled as a
  projection frame, as another writer may emit it. The latency evidence is the paired leaf gate with
  `keyBytes=1,8` (and `-p keyBytes=4`), run in a timing slot.
- Second finding: the paired gate rerun on the corrected writer (20 accepted pairs) cleared cold
  materialization and value reference for the one-byte cohort but still measured the warm cached key
  lookup 11.4-11.8 % slower than main (38.3 -> 42.7 ns). Both builds ran the same inlined generic
  binary search with a per-byte suffix loop; the branch's copy, with the u16 directory and the
  packed-body dispatch, spilled more live values around that loop. The lookup of a probe suffix
  shorter than a word now compares one masked eight-byte load per step, as eight-byte keys already
  did, and falls back to the byte comparator only where the word would leave the slot segment.
  `HOTLeafPageShortSuffixSearchTest` checks it against unsigned lexicographic order on writable
  leaves and compact images and counts one suffix load per step.
- Lesson: a writer eligibility rule must name the class the read cost depends on and be measured on
  every cohort it leaves packed. A gate that only covers cohorts already moved to the cheap form
  proves nothing about the rule. See [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
