---
kind: note
---
# Distinguish discovery from execution

A real Gradle dry-run can discover parameterized tests and still trip an execution-count guard.
For discovery probes, validate the emitted selection against an independent inventory and disable
execution-only guards locally. Exercise real prerequisite tasks as well as controlled fixtures.

Tests outside the budget package need explicit selectors in the published work-budget command;
class names containing “Work” do not make a package wildcard select them.
