---
kind: row
---
| Point reads of the last revision cost 1.5 % more instructions with packed HOT leaves, which looked harmless. Those leaves are merged from fragments, so both arms read ordinary slots there. In the first revision, where packed leaves are read in place, the same text lookup cost 5.5 % more. A single count of the same read was also 12 % or 42 % off in some processes. | Check by a profile of methods that a benchmark runs the code that changed. Repeat a count in several processes and compare medians, and collect garbage before the counted calls. | [What costs more than on main](HOT_LEAF_SECTIONS.md#what-costs-more-than-on-main), `hot-leaf-timing.sh` (`COUNT_RUNS`), `HotLeafCountMain` |
