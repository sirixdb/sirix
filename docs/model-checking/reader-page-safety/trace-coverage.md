Real coverage: 24/31 (77%)

What the traces of the real classes show, and what they do not. An action counts when the event comes
from the product method itself. The steps inside a method (one compare-and-set, one read of a flag) are
not observable without a change of the product, which this work does not make: the model runs them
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

## Runs

| Set | Traces | Matched |
|---|---|---|
| Seed 1, in [traces/](traces), 12 files | 1,200 | 1,200 |
| Seed 2, 11 files, not committed | 3,300 | 3,300 |
| Falsified by [falsify.py](harness/falsify.py) from the committed set, one part of the final state changed | 240 | 0, as it must be |

In the committed set 626 of 1,200 traces have operations of two threads that overlap in time; the
others check the sequential behaviour only.

Findings in the committed traces: 17 of the 100 `close` traces end with a guard that nobody returns
(F2, the leak), and the model reproduces them. The lost guard of F2 and the lost page of F1 are in none.
F3 would not be seen: a trace of `guards_hot` records that the frame was given back once, not when.

Two limits of `TraceClose`:

- It allows two steps that `SessionClose` does not have: the reader, or the close, meets the guard field
  that the other has cleared and stops with an exception. TLC has not checked what follows such a step.
- A move may stay on its page in the model, so a wrong page number of a move that a later one follows is
  accepted (9 of 20 traces changed that way).
