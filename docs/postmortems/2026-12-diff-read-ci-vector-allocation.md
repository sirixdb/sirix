# Bug: Diff string allocation depends on the platform vector width

- Fix / issue: REST-303, REST-305, REST-309; PR #1546 CI repair.
- Symptom: the exact-zero UTF-8 output budget allocated 5,582,304 bytes on both
  macOS ARM and Linux ARM, failing both core partitions on each platform.
- Trigger: emit escape-required stored strings in the no-top-tier allocation lane
  on a 128-bit vector platform. Longer escape-free strings trigger the same issue.
- Root cause: the diff writer called the ordinary writer's vector escape prescan
  before its scalar emitter. Without intrinsic compilation the prescan materializes
  vector and mask objects. The preferred vector width made the original short
  fixtures take only the scalar prescan on the developer's x86 host.
- Invariant and affected sites: stored names, old names, and string values must all
  use allocation-free UTF-8 emission. The shared byte-string writer now goes
  directly to its existing scalar emitter, which copies unescaped runs in bulk.
  The redundant malformed-byte fallback was removed: all three callers supply
  the valid UTF-8 bytes of stored JSON strings.
- Why tests missed it: the original input strings were shorter than the x86 vector
  width. The regression now includes long ASCII, multibyte and escaped values,
  reaching the prescan on every supported vector width before the fix.
- Regression tests: `DiffReadWireTest` checks wire spelling against the ordinary
  read's escaping contract; `DiffReadWireAllocationBudgetTest` uses the independent thread
  allocation counter requires zero and detects planted allocations. Before the
  fix, the expanded test under `JAVA_TOOL_OPTIONS=-XX:MaxVectorSize=16` allocated
  45,367,296 bytes; after the fix the same test passes its exact-zero windows.
  The lexical assertions now run in the ordinary/PIT lane instead of sharing the
  allocation-only class that PIT excludes.
- Other CI evidence: enable the newly landed core conformance suite and associate
  it with the changed core classes rather than selecting only a narrow budget
  fixture; remove dispositions for deleted flat-diff methods and re-confirm the
  unchanged Vert.x non-null query-list contract. Widen child-range arithmetic
  before computing its long aggregate count for Sonar's reliability check.
- Lesson: [vector-width allocation coverage](../lessons.d/diff-read-ci-vector-allocation.md).
- Vision check: preserves identical historical JSON results and the specified
  allocation bound without changing defaults or adding a fallback path.
