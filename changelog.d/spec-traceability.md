---
section: Added
---
- **The specification is checkable.** Tests cite the requirement they verify with
  `@Verifies("<ID>")`, and `spec/tools/spec_trace.py` reports every MUST without a test,
  every requirement that only an opt-in CI lane verifies, every citation that leads nowhere, and
  the requirements a pull request touches. The CI job is report-only; `spec/waivers.yml` and the
  repository variable `SPEC_TRACE_BLOCKING` are the documented way to make it blocking
  (CONV-401 to CONV-406). The PR mutation lane also runs the tests that cite a changed source's
  requirements.
