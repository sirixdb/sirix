# Bug: five bounds of the narrow aggregate columns were missing

- Fix / issue: found by a second reader of the pull request before it was merged; none of the faults was ever on
  `main`. Rules: [FMT-602](../../spec/FMT-disk-format.md#fmt-602--aggregate-group-heads-in-narrow-columns),
  [FMT-604](../../spec/FMT-disk-format.md#fmt-604--aggregate-part-chunks-limits-and-refusals).
- Symptom: (1) a valid part whose last endpoint starts in the last eight bytes of its last chunk was refused as
  "Missing temporal aggregate chunk": a part of exactly 2,048 or 4,088 bytes. (2) A changed shift octet moved
  endpoints out of the domain; a fold shifted them back in and stored a total for the wrong place, where every read
  refused the part. (3) A group head whose base or width was not the smallest was accepted, so one set of parts had
  several stored forms. (4) A fold of sums failed with `long overflow` although every stored prefix and every
  difference fits. (5) `AggregateSummary.present(1431655765)` answered the record count and
  `min(Integer.MIN_VALUE)` answered lane 0.
- Trigger: (1) height 14, one extrema lane, 1,160 endpoints of 14 bits: the part is 2,048 bytes and the last endpoint
  starts at bit 16,320. (2) One record `[4, 5)` at height 62 with the shift octet set to 62. (3) The head
  `01 00 01 00 01 01 03`. (4) Prefix counts `-2, Long.MAX_VALUE - 2, 0` folded with `2, 1, 0`. (5) A lane whose
  multiple wraps around in `int`.
- Root cause: each bound existed for one user of the bytes and not for the next. (1) The search for an endpoint took
  the chunk from the bit where the endpoint starts; chunks overlap by eight bytes, so that bit can lie past the
  start of a chunk that does not exist, and only the field reader capped the number. (2) The domain was checked
  after the shift; a shift takes the high bits away. (3) The head reader checked lengths and padding and derived the
  numbers, but never compared them with what a writer would have chosen. (4) The fold added a prefix and took the
  one before away afterwards; the old form took the difference first. (5) One array replaced three, and its index
  is a product.
- Why tests missed it: (1) random parts hit one bit position in 16,320 only by luck, and no test built a part by its
  length. (2) The changed-byte tests compared the open part with a list, not the fold with the open part. (3) The
  head tests wrote heads with the writer. (4) Random sums stayed far from the ends of `long`. (5) The lane tests
  used lanes next to the valid ones.
- Regression test: `TemporalAggregatePartFormatConformanceTest` (`anEndpointInTheLastEightBytesOfAPartIsReadInItsLastChunk`,
  `aShiftThatTakesAnEndpointOutOfTheDomainIsRefused`, `aFoldAddsTheDifferenceOfTwoPrefixesAndNotOneAfterTheOther`,
  `aChangedByteBeforeThePackedRegionMeansTheSameToEveryReader`), `TemporalAggregateHeadFormatConformanceTest`
  (`aHeadWhoseBaseOrWidthIsNotTheSmallestIsRefused`, `everyChangedByteOfAHeadIsRefusedOrIsTheHeadOfWhatItSays`),
  `AggregateSummaryTest.aLaneOutsideTheAnswerIsRefusedAlsoWhereItsPlaceWrapsAround`. Each fails on the code before
  the repair.
- Lesson: see [LESSONS](../LESSONS.md). A bound belongs to the one check of the header, and every reader of the
  same bytes is compared with every other one over every changed octet.
