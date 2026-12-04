# Bug: interrupted diff-read rounds discarded measurement evidence

- Fix / issue: review R1; REST-311's requirement to retain every measured process.
- Symptom: a later failed case discarded earlier completed timings from the same round;
  an invalid response also discarded its own completed timing.
- Trigger: measure the 100k case, then time out on the 1M case; alternatively receive an
  unexpected source, malformed JSON, wrong revision pair or wrong fixture counts.
- Root cause: measurement evidence crossed the ownership boundary only after validation
  and reached the ledger only after every case and the final admission probe succeeded.
  Evidence retention incorrectly depended on eligibility for acceptance.
- Why tests missed it: synthetic tests supplied successful measurements and nonzero
  admission outcomes, but never interrupted measurement or response validation.
- Regression test: `DiffReadEvidenceTest.test_interrupted_round_preserves_timings_before_propagating_failure`
  in `bundles/sirix-query/bench/common/test_diff_read_benchmark.py`; run
  `python3 -m unittest discover -s bundles/sirix-query/bench/common -p test_diff_read_benchmark.py`.
  The oracle is REST-311: all measured requests must appear in the ledger, and an
  incomplete round contributes no accepted samples. Injected HTTP outcomes and a
  deterministic clock check exact durations in the real ledger for all three families
  and both visit orders, including startup, cleanup and admission-probe failures.
  Running the regression against the original HEAD driver reproduced 126 evidence-loss
  assertion failures with no harness errors; the fixed driver's focused module passed
  all six tests.
- Lesson: publish timing evidence independently of response validity, and flush an
  interrupted round before allowing its error to escape. See [LESSONS.md](../LESSONS.md).

## Vision check

Contract class: restore (REST-311 evidence retention).

| Rule of the vision | Verdict | Evidence from the diff |
| --- | --- | --- |
| The advantages to protect | aligns | Only the HTTP benchmark harness changes; storage and revision access are unchanged. |
| History is the data model | aligns | No database writes or revision lifecycle changes. |
| Speed is part of correctness | aligns | The ledger retains rejected evidence; the clock still stops at the last response byte. |
| A fast answer is the same answer | aligns | Source, revision and count validation still propagate errors. |
| The specification decides behaviour | aligns | REST-311 supplies the regression oracle; tests inspect emitted ledger rows. |
| One format, one route | aligns | The existing ledger consumer records both accepted and rejected rows. |
| A library first | aligns | No production engine or server changes. |
| Scope | aligns | The change repairs evidence retention in the existing benchmark. |
