# Durability evidence became stale after a CI dependency fix

- Fix / issue: PR #1601, Evidence manifest check (CONV-307).
- Symptom: both `crash-harnesses` and `crash-results` were rejected as stale.
- Trigger: updating the PyYAML pin in `.github/workflows/gradle.yml` after recording
  the crash runs; rebasing onto newer base changes also invalidates the old record.
- Root cause: command evidence must describe the submitted tree, allowing only the
  neutral changes defined by CONV-307. Workflow changes are not neutral, even when
  they do not alter the crash task. The dependency fix retained both older entries.
- Why tests missed it: the Python tests verify tooling behavior, not the freshness
  of this branch's recorded runs. The dedicated evidence check caught the omission.
- Regression check: run `python3 .github/scripts/evidence_manifest.py check
  --base-sha <base> --head <full-head-sha>`. Before refreshing, it rejects both entries;
  after rerunning the recorded Gradle command and report checker on the rebased head
  and updating both commit fields, it accepts them. CONV-307 is the independent
  oracle; simply relabeling unexecuted evidence would violate it.
- Refreshed execution: all 24 cases passed without skips or retries on the rebased
  commit recorded in the manifest. Gradle completed in 149 seconds including the
  rebuild; the report checker accepted the 3 power-loss, 1 injection and 20 derived
  cases. The earlier five runs remain historical runtime and flake evidence.
- Lesson: [refresh every affected evidence entry after fixes and rebases](../lessons.d/durability-evidence-freshness.md),
  collected into [LESSONS.md](../LESSONS.md).
