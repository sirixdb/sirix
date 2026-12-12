---
kind: note
---
## Know what a judged median is made of before explaining its verdict

A median over unlike measurements is one of them, and says nothing about the rest. The load's
median commit time is a 47 ms commit of a small resource; the 2 s commits whose growth was
diagnosed and fixed never enter it, so the fix was right and the verdict did not move. Before
attributing a verdict, list which measurements the judged figure can be, and check that the suspected
cause changes those. When a commit is slower although its thread used no more CPU, look at what it
waits for: record every sync with its thread, and count how often a background sync is in flight.
A step that gets faster moves everything after it earlier, into whatever a background job is doing
then; confirm such a reading by delaying the step back and seeing the cost go.
See [the strict eviction priority postmortem](postmortems/2026-12-08-strict-eviction-priority.md).
