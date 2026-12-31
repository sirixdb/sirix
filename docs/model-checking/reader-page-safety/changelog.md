# Changes of the models after their first version

| Model | What showed it | Change |
|---|---|---|
| FrameSlots | counterexample of `Progress`: the operating system refused forever | the number of refusals is bounded (`MaxOsFaults`); no fairness is claimed for a fault |
| FrameSlots | traces: 18 of 100 did not match | a transfer claims a batch of slots, not one; classes have weights |
| OverflowBudget | traces: 11 of 100 did not match | a release on a retired owner tries to close it and releases its references again; a retired owner that is still guarded can be guarded again |
| FragmentCombine | traces: none matched | the harness read through a transaction that already held the page, and the page has four fragments, not three: harness and configuration changed, not the model |
| FrameSlots | traces | the harness took the whole budget for frames; an eighth of it belongs to aggregations |
| PageGuards | counterexample of `NoFreeWhileHeld` | the read of the orphan mark became its own step; `Recheck` (the repair) and `OnlyUnguarded` (eviction) were added. The fault was then reproduced on the code |
| SessionClose | the repair of F2 | the exchange (`Take`) and the look at the latch (`Look`) are switches; the two steps that ended in an exception are now part of the model (`MC_hunt_close_null`) and no longer an addition of the trace spec |
| MiniPages | counterexample of `NoOldEntry` in the first version | not a fault of the model: F5. The removal under the stripe lock became the switch `LockedSweep` |
| MiniPages | traces | a page counts its entries, so that the number at the end can be compared |
| WriterClose | traces | a change is many writes in the code and may fail at any of them once the close has begun; the trace spec allows that |
| SessionClose | traces: the close always came before the first move | the harness spreads the start of the close; the model did not change |
| WriterGate | the repair of F4 | new: the lock as it is in the code now, with its two words, loads, background commits, a timed commit and a close that gives up and comes back. `WriterClose` stays as the model of the code before |
| WriterGate | a shredder that is called on its own held up timed commits | the operation `shred` gives way between two records; the code does the same |
| WriterGate | a test of the query module: a cancelled `jn:load` whose connection stalls could not be closed | `Pause`: a load that waits for its input lets a close go first and nobody else (`MC_hunt_gate_stall`, `MC_hunt_gate_half`); a close can also be refused and give the lock back |
| WriterGate | `CloseEnds` in the first version of `Pause` | not a fault of the code: the model let a load wait for input again and again without a record |
| WriterGate | traces | `TraceWriter` checks the repaired code, where an operation is done or refused as a whole; it no longer has to allow a change that fails in the middle |
| GateOrder | the repairs of the commit met the lock of the transaction | new: the order in which a close, a truncation, a commit and the maintainer of derived indexes take their locks, and what the background part of a commit needs to end (TXN-506 clause 7) |
| `validate_traces.sh` | a trace file that did not exist counted as "no error" | no traces is a failure |
