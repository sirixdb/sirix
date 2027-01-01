# Bug: the allocation leg of the node-history kit had no warm-up

- Fix / issue: `node-history-timing.sh`; found in a trial run, before any run that counts as evidence.
- Symptom: `pointRead` over the store `BURSTS` allocated 962 bytes per operation against 907 on main,
  while the stage `count` showed 668. CONV-302 would have failed the candidate.
- Trigger: `-bm ss -bs 100000 -wi 3 -i 3`. The three measured iterations gave 1,549, 668 and 669 bytes.
- Root cause: `-bs` sets the batch of the measured iterations. That of the warm-up is `-wbs`, 1 by
  default, so three reads were the whole warm-up. Everything was compiled in the first measured
  iteration, and the Vector API makes objects until its callers are compiled: about 30 MB once per
  process here.
- Why tests missed it: the command was taken from the documentation of the shared tools, and without
  vectors the first iteration was only 1 to 8 % above the others, below the difference of the arms.
- Regression test: `AllocationLegTest` in `test_node_history_counts.py`. The kit runs the same check
  on every leg before the ledger sees it. With `-wbs` and `-Xbatch` two processes gave the same bytes
  for all eight series of both arms.
- Lesson: see the fragment `history-kit-allocation-leg-warm-up.md` in
  [lessons.d](../lessons.d/README.md).
