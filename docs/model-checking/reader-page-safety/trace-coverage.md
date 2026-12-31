Real coverage: 35/47 (74%)

What the traces of the real classes show, and what they do not. An action counts when the event comes
from the product method itself. The steps inside a method (one compare-and-set, one read of a flag) are
not observable without a change of the product: the model runs them
unseen between the start and the end of the operation. The guide of Specular asks for 90 %.

## Actions

| Model | Observed | Not observed |
|---|---|---|
| PageGuards (both kinds) | acquire, release, retire | |
| StampRead | optimistic read, close, reuse of the frame, release of the reused frame | transfer of the frame to another class; a releaser that fails |
| FrameSlots | allocate, release, transfer between classes (32 of 100 traces) | relief through a page cache; shutdown; an operating system that refuses the release |
| CacheSweep | load and guard, release, clock eviction, take-over, `clear`, resource sweep | |
| FragmentCombine | read of a page of four fragments, eviction of fragments and combined pages | a read that fails |
| OverflowBudget | read, retirement of an owner, `clear`, eviction by the FIFO | |
| SessionClose | move, close | eviction beside the close |
| DatabaseRemoval | move of a reader, `removeDatabase`, read of a new database at the same path | eviction beside the removal |
| WriterClose | change, close, other owner that takes frames | commit beside the close; commit of the other owner |
| MiniPages | lookup that admits an entry, read, `invalidate` | promotion, eviction by the clock |
| LookupCache | lookup that keeps its answer, `invalidateResource` between two contents of a file | |

## Compared state

| Model | Result of each operation | State at the end |
|---|---|---|
| PageGuards | guard granted or refused | guard count, orphan mark, closed, times the frame was given back (`KeyValueLeafPage`: closed or not) |
| StampRead | proved or rejected, and whether proved bytes were the page's own | closed, number of later owners |
| FrameSlots | class and number of the slot | charged bytes, recycled bits, credit, minted and returned slots of both classes |
| CacheSweep | which page the reader got | mapped page, number of loads, open pages |
| FragmentCombine | whether every fragment's value was in the page | guards, cached fragments, cached combined pages |
| OverflowBudget | which payload the reader got | charge, which references hold a payload |
| SessionClose | move done or refused | per page: guards too many, exact or too few. The product holds two guards per reader (cursor and engine), the model one, so only the sign is compared |
| DatabaseRemoval | move done or refused; which database the new reader sees | pages of the removed database in the cache, their guards |
| WriterClose | change done or refused | whether a frame of the new owner was written; whether the writer is closed |
| MiniPages | whether a read page has entries from before the sweep, after it, or both | the same of the page that is left, and its number of entries |
| LookupCache | answer kept, dropped or not found | which answer the cache gives |

## Runs

| Set | Traces | Matched |
|---|---|---|
| Seed 1, in [traces/](traces), 16 files | 1,600 | 1,600 |
| Seed 2, 16 files, not committed | 4,800 | 4,800 |
| Falsified by [falsify.py](harness/falsify.py) from the committed set, one part of the final state changed | 320 | 0, as it must be |

All were recorded with the repairs of F1 to F3 in the code. In the committed set 926 of 1,600 traces have
operations of two threads that overlap in time; the others check the sequential behaviour only.

Findings in the traces:

- F2: none of 400 `close` traces ends with a guard that nobody returns; before the repair 17 of 100 did. In 26
  of them the close came between the moves.
- F5: 4 of 400 `mini` traces end with an entry from before the sweep, and the model reproduces them.
- F4: no `writer` trace has a frame written by the closed writer. `SessionCloseDuringWriteTest` shows it.
- F3 would not be seen: a trace of `guards_hot` records that the frame was given back once, not when.

Two limits:

- `TraceClose` accepts a move that stays on its page in the model, so a wrong page number of a move that a
  later one follows is accepted.
- `TraceWriter` lets a change that overlaps the close fail at any step, because a change is many writes in
  the code and one in the model.
