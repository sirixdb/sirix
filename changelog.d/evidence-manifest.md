---
section: Added
---
- **Evidence that is not a CI check is bound to its commit.** A pull request can record timed
  ledger runs, local commands and fail-before proofs in an evidence manifest under
  `.github/evidence/`, each with the commit it ran on; the `Evidence manifest` check fails when an
  entry was produced on a commit that differs from the head in anything but documentation,
  changelog fragments, Markdown or comments. `fail_before.py` proves a regression test fails at the
  merge base with only the head's test sources applied and passes at the head, and writes both
  results into the manifest. Rules CONV-307 and CONV-308:
  [Verification](docs/VERIFICATION.md#evidence-manifest).
