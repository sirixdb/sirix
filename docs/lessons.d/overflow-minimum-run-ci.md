---
kind: note
---
# Minimum runs and current mutation evidence

Derive accepted codec fixtures from every opcode form at its minimum legal length, including
short and long forms of the same run, and read each through every verification route. Longer-run
fixtures cannot prove that a two-byte run is accepted. Reconcile dispositions with the completed
PIT report: CONV-202 requires withdrawing an equivalence claim when an in-lane test detects its
exact identity; an older rationale cannot override current detection evidence.

Validate lesson artifacts with the fragment checker too: a Markdown note without `kind: note`
front matter cannot be collected and blocks the changelog CI check.
