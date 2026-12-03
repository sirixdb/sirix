# Bug: frame transfer search, classification and rollback

- Fix / issue: MEM step 1 review R1–R4 on `fm/sirix-unified-pool-step1`.
- Symptom: refilling returned slots and successive transfers repeat cleared-prefix searches;
  zero-copy HOT pages advertise their payload class instead of their retained frame class;
  macOS tests reject valid range normalization; failed metadata allocation strands admission or mappings.
- Trigger: drain and refill a populated class in multiple batches; deserialize a 4 KiB HOT payload
  inside an 8 KiB frame; advise an unaligned macOS slice; fail version metadata materialization or
  transfer preparation after reserving the seven regions.
- Root cause: searches retained no progress between requests; slot relief treated cache weight as
  ownership; the platform test generalized Linux alignment rules to Darwin; resource publication
  preceded fallible metadata preparation and its rollback boundary.
- Why tests missed it: small functional transfer examples asserted results without bounding search
  work, HOT classification covered record pages only, native failures used Linux-specific inputs,
  and rollback coverage stopped at reservation refusal rather than subsequent metadata preparation.
- Regression tests: `FrameSlotAllocatorSearchProgressTest` bounds scan work and exercises both
  wrap directions; `HOTLeafPageFrameClassTest` checks the backing frame through promotion and close;
  `PosixVirtualMemoryTest` uses injected native failures and confines alignment rejection to Linux;
  `FrameSlotAllocatorFailureRollbackTest` injects both metadata-stage failures. Run with
  `./gradlew :sirix-core:test --tests '*FrameSlotAllocatorSearchProgressTest' --tests '*HOTLeafPageFrameClassTest' --tests '*PosixVirtualMemoryTest' --tests '*FrameSlotAllocatorFailureRollbackTest'`.
  No failing-before run was performed because this review phase permits verification only after
  all fixes. The independent oracles are MEM-101/103/105/109 and the platform advice contract.
- Vision check: preserves revision data and the existing read/reuse fast paths, bounds allocation
  search work, and implements the approved single-pool policy without introducing a default.
- Lesson: carry search progress across cold requests, classify ownership from the allocation,
  separate platform rules, and complete fallible preparation before publishing resource ownership.
  See [the lesson fragment](../lessons.d/frame-transfer-lifecycle.md), collected into
  [LESSONS.md](../LESSONS.md).

## CI follow-up: boundary ownership and search evidence

- Symptom: [PIT run 46711017475](https://github.com/sirixdb/sirix/actions/runs/46711017475)
  completed with eight unresolved changed-line survivors. The separate native smoke run failed
  during GraalVM setup with HTTP 500 responses, before executing project code.
- Root cause: HOT ownership tests omitted the valid packed coordinate zero. Search tests filled
  whole bit-set words and OS granules, leaving sparse suffixes and partially minted final words
  unchecked; the refill bound also admitted repeated cleared-prefix work at the fixture's size.
  Redundant cursor normalization and a second cursor-advance path obscured the invariant that
  published cursors are in range and minted ranges only grow.
- Fix: retain the returned cursor at the claimed word and let the existing scan loop advance and
  wrap; remove unreachable range resets. Keep the existing granule alignment and transfer policy.
- Regression contracts: MEM-103/104/105 supply the oracle. A fresh independent allocator's first
  4 KiB frame must be eligible for real HOT cache eviction. Sparse transfers must reach a free
  slot after an empty suffix and wrap across a partially minted final word. An incomplete OS
  granule stays charged and contributes no candidate probes; dense refill work is bounded by
  one probe per frame plus two boundary probes per minted word. The cache and allocator execute
  normally; only allocator selection and the OS boundary are substituted.
- Verification: `FrameSlotAllocatorFrameTransferTest.mem103HotSlotReliefIncludesClassZeroSlotZero`
  and `FrameSlotAllocatorSearchProgressTest`, plus changed-line PIT. The original CI artifact is
  the failing-before mutation evidence; the ordinary implementation already satisfies the added
  behavior cases, so no failing-before ordinary-test run is claimed.
  Local verification completed with 39 selected tests (38 passed; the existing macOS recharge
  case skipped on Linux), and all 305 changed-line mutants resolved: 292 killed, 12 timed out,
  one existing reviewed equivalent. `pr_mutation.py dispositions --check` passed against the
  complete report and census after compiling REST and CLI classes for the historical inventory.
- Vision check: preserves frame ownership, returned-slot reuse and linear search cost without
  changing defaults or adding a fallback. See the existing lesson fragment.
