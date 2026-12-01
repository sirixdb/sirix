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
