---
kind: row
---
| The mutation lane read "not covered" as a statement about the tests. PIT had given up on instrumenting the class and said so only on an error stream that a test had replaced. | Separate "measured and not covered" from "not measured", and take the evidence from the component that failed, not from a log line. Preserve failure metadata when rereading artifacts; missing instrumentation evidence cannot establish measurement. Run the tooling's tests against the release the lane runs. | [Large classes in the mutation lane](postmortems/2026-12-31-pr-mutation-large-class.md), `FrameOperationLimitTest`, `test_pr_mutation_uninstrumented.py` |
