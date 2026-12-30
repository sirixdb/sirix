---
kind: note
---
# Assert outcome and diagnostic retention separately

When cleanup changes an uncertain outcome into an ordinary failure, assert both the persisted cleanup result and the original failure retained as diagnostic detail. For failed cleanup, assert the unchanged outcome and the cleanup failure. Exercise every shared error translation; the top-level exception type alone does not prove that operators can diagnose the failure. See the [postmortem](../postmortems/2026-12-creation-cleanup-diagnostics.md).
