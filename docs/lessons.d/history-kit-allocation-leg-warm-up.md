---
kind: row
---
| JMH's `-bs` sets the batch of the measured iterations only. An allocation leg with `-bm ss -bs 100000 -wi 3` warmed up with three single operations, and its first measured iteration carried what compiling allocates. | Pass `-wbs` with `-bs`, compile in the foreground, and refuse a result whose warm-up batch is smaller. Look at the raw iterations of a surprising figure before explaining it. | [Warm-up write-up](postmortems/history-kit-allocation-leg-warm-up.md), `test_node_history_counts.py` |
