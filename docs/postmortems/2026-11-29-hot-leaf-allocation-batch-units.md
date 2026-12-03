# Bug: allocation checker compared single-shot batches as logical operations

- Fix / issue: local product validation of the HOT leaf allocation gate under CONV-302.
- Symptom: unchanged uncached-selection allocation was reported as a 768 to 1,323 B/op
  regression. Those figures were differences per 100,000-operation batch: approximately
  0.008 to 0.013 bytes per logical operation, below the existing one-byte profiler-noise limit.
- Trigger: run both documented width/content cohorts through JMH with `-bm ss -bs 100000
  -wi 3 -i 3 -prof gc`, then pass the resulting JSON directly to the allocation checker.
- Root cause: JMH single-shot GC metrics count bytes per batch. The consumer averaged fork
  samples but omitted `measurementBatchSize`, so its B/op comparison and output labels used
  batch units. Different arm batch sizes could also change the verdict without changing
  allocation per logical operation. The protocol's existing `bench_ledger.py` importer already
  normalizes this producer contract, but this separate consumer did not.
- Why tests missed it: executable checker fixtures represented unbatched B/op metrics only;
  no fixture carried single-shot mode or batch size, despite the guide requiring the protocol's
  allocation settings.
- Regression test: `test_single_shot_batches_compare_logical_operation_allocation` invokes the
  real checker with equal and different batch sizes, a sub-byte profiler residual and a genuine
  two-byte-per-operation loss. Its oracle is CONV-302's logical-operation unit and the fixed
  input allocations. `test_single_shot_requires_a_positive_integer_batch_size` rejects absent,
  zero, negative, boolean and string batch sizes. Run
  `python3 -B -m unittest discover -s bundles/sirix-benchmarks/scripts -p test_check_hot_leaf_allocation.py`.
  Before the fix these regressions produced seven failing subcases; after the fix they pass.
  The retained real five-fork measurements also pass after normalization; no timed figure
  from the profiler processes is used as latency evidence.
- Mutation verification: isolated CLI counterfactuals removing normalization, ignoring single-shot
  mode, admitting boolean batch sizes, defaulting an absent batch size, and rejecting batch size
  one all fail the behavior tests. Reviewed disposition for changing `batch_size < 1` to
  `batch_size < 0`: zero still exits nonzero at division, negative sizes still fail validation,
  and positive integer normalization is identical. The written accept/refuse contract does not
  distinguish those zero-size diagnostics. Keep the explicit validation for its useful message;
  do not add a test solely to distinguish the exception text. No engine mutants are introduced
  by this test-tool repair.
- Vision check: corrects measurement units while preserving the existing one-byte-per-operation
  noise limit and workload identities. Engine behavior and writer defaults are unchanged.
- Lesson: name both the producer's measurement unit and the logical operation when consuming
  benchmark results, and exercise batching through the real consumer. See the
  [lesson fragment](../lessons.d/hot-leaf-allocation-batch-units.md) and [LESSONS.md](../LESSONS.md).
