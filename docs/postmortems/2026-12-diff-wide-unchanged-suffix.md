# Bug: A small change still walks the entire wide unchanged suffix

- Fix / issue: [REST-306/309/311](../../spec/REST-api.md#rest-306--depth-cap-change-budget-and-unchanged-runs), SDV-123.
- Symptom: the recorded diff and the sparse computed diff found only ten changed objects
  but still built a row for every sibling in the document's wide array. Extending the
  unchanged suffix increased cursor work and scratch memory even though the response
  replaced that suffix with a single run.
- Trigger: create a flat array of objects, each with six primitive members, and change
  the same ten fixed object/member positions. Extend only the unchanged tail in a
  second fixture.
- Root cause: the comparison established unchanged child order and the full affected
  ancestor set, but the tree builder discarded this evidence at each child-list boundary:
  it enumerated every sibling to compute the run's count, first/last keys, and weight.
  Stored child and descendant totals already determine the exact remainder after the
  prefix and all affected direct children have been classified. The affected direct
  children are the union of the old and new ancestor edges; considering only the new
  edges would miss deletions below a retained child.
- Why tests missed it: response-size tests assert the grouped result, not the cost
  of discovering an unchanged run. The initial sparse-page comparison test grew an
  unchanged *subtree*, rather than the root's unchanged sibling suffix.
- Regression test: `DiffReadFixedPositionRunWorkBudgetTest` tests 1,000 and 10,000
  heterogeneous object subtrees with the same ten updates or nested deletions.
  It compares both sparse sources byte for byte to a full scoped endpoint comparison,
  checks exact run length and independently summed heterogeneous subtree weights, and
  checks identical cursor work as the suffix grows. Both cases pass.
  Before-fix execution: at 369b52f0a with only its production change reverted
  (`DiffReadCandidates`, `DiffReadDisplay`, `DiffReadTree` restored to the parent) and the test
  kept, both rows fail `recorded work must not grow with the unchanged suffix`: 3,217 versus
  30,217 recorded reads (counts off) and 3,205 versus 30,205 (counts on). With the change
  re-applied in the same tree, both rows pass. An additional
  untimed six-member uniform-object differential found 575 recorded reads at both
  widths for updates, 603 for nested deletions, and 29,000–300,000 reads in the full
  comparison control. No wall-clock result is claimed.
- Lesson: the response budget is not a work budget. Keep structural-order evidence
  through grouping, including the union of both endpoint paths. When stored totals
  already account for the remaining unchanged sibling interval, emit its summary
  without enumerating that interval. This optimization skips the suffix after the
  last candidate; other gaps still need the direct-list work REST-309 allows.
