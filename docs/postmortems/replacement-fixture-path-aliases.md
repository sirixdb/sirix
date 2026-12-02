# Bug: replacement fixtures compare aliased temporary paths

- Fix / issue: PR #1527, macOS core-non-index job 143115559239.
- Symptom: rename failure injections do not fire and companion metadata positive controls fail;
  the forked common-pool regression inherits the same fixture failures.
- Trigger: the temporary directory uses a symlink spelling, such as macOS `/var` versus
  `/private/var`, while resource configuration canonicalizes its parent.
- Root cause: fixture paths and production paths identify the same directory but are unequal
  `Path` values. Exact Mockito matchers fall through to real operations and cache lookups miss.
- Why tests missed it: the ordinary Linux temporary directory has no alias. Fault injections
  asserted publication failure without separately verifying that the intended fault ran.
- Regression contract: TXN-405's unchanged-content/history and refusal assertions must also hold
  with a symlinked temporary root. Canonicalize the existing fixture root before deriving paths;
  verify every injected boundary, including both publication and restoration faults. The oracle
  remains TXN-405, not path spelling; a real successful rename in place of the injected failure
  must fail the test. Run `ResourceReplacementTest` with `TMPDIR` pointing through a symlink,
  and run `ResourceReplacementForkedJvmTest` at its pinned parallelism values 1 and 2.
- Regression evidence: before the fix, the four publication fault cases and two derived-owner
  cases all failed under a symlinked temporary root. After the fix, all 136 replacement cases and
  both forked cases passed under a symlink to `/tmp`, without skips or diagnostic output. Local
  logs and JUnit reports are retained in `build/ci-path-portability/`. The worktree volume is
  eCryptfs (`NAME_MAX=143`), so the maximum-name fixtures require the normal `/tmp` test volume
  (`NAME_MAX=255`); their assertions were retained verbatim.
- Diagnostic contract: retain a small raw snapshot of the interrupted fixture before recovery
  can rename/delete it. Only on failure, report existing directories, data lengths, revision-root
  offsets, length prefixes and stored/actual payload hashes before and after recovery, together
  with the original refusal. Diagnostics must neither heal files nor replace the original failure.
  Corruption remains unresolved until macOS supplies evidence; no product behavior changes here.
- Diagnostic evidence: temporary probes changed a published root payload and zeroed its length
  prefix. Both were refused by format preflight, and emitted before/after facts retained root key
  `14360`, the mismatching hashes or zero declared length, and the original exceptions. The probes
  were removed; `diagnostic-probe-validation.txt` in the evidence directory records the output check.
- Vision check: strengthens evidence for complete, readable replacement histories without changing
  defaults, engine work or public behavior.
- Lesson: canonicalize filesystem fixture roots and verify fault delivery; see
  [LESSONS.md](../LESSONS.md).
