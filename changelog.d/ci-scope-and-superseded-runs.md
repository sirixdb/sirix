---
section: Changed
---
- **CI starts only the jobs a pull request can affect, and says which it left out.** One rule, checked
  by tests, compares the changed files with the modules each job tests; a file it does not know starts
  every job. The new check `CI verdict` lists every check as passed, left out, failed or not judged,
  and fails for the last two. A new push cancels the older runs of the same pull request and never a
  run on `main`. Large changes are mutation-tested in parts under
  [CONV-207](spec/CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs),
  the isolated `sirix-core` test tasks run once per platform instead of in every lane, macOS runs one
  of its three lanes on a pull request and all three on `main` and nightly, and the *Work
  budgets* command block runs every class that asserts engine work. See
  [Verification](docs/VERIFICATION.md#which-jobs-a-pull-request-runs).
