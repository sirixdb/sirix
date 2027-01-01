# What the repaired query engine costs

The repaired query engine gives other answers in the cases that the
[changelog](../CHANGELOG.md) lists under "Changed". This document has the price of a query
with it, and the two places where a query got dearer.

## How it was counted

Instructions, counted with callgrind for each query after its warm-up, with the first compiler of the JVM (C1) and one
processor. "Released" is the integration branch at 1ad85a60b with Brackit 1.0-alpha10, "repaired" this line at f3d7418c7 with the
repaired engine. "Whole" counts
everything between start and end of a query, "compiled" only the compiled Java methods. Allocation is in bytes. The
document of the path queries has 100 elements `i` with an attribute, an element `n` and an element `m` with two `c`.

| Query | Compiled | Whole | Allocation, released | repaired |
| --- | ---: | ---: | ---: | ---: |
| `/r/a` | +1.2 % | +2.7 % | 70,143 | 71,087 |
| `string(/r/a/@k)` | +1.9 % | +0.3 % | 74,074 | 75,115 |
| `count(/r/i/n)` | +0.4 % | +1.2 % | 217,095 | 218,486 |
| `count(//n)` | +0.1 % | +3.2 % | 161,116 | 161,930 |
| `for $i in /r/i return $i/n/text()` | +0.6 % | +1.4 % | 398,820 | 398,809 |
| `count(//i/n)` | −18.4 % | −1.8 % | 331,699 | 293,047 |
| `let $d := /r/i return count($d/m/c)` | −20.8 % | −4.0 % | 433,841 | 359,302 |
| `count(/r/i/n/..)` | −9.9 % | −0.9 % | 364,332 | 332,383 |
| `count(/r/i/n/ancestor::*)` | −3.4 % | 0.0 % | 580,681 | 592,283 |
| `count(/r/i/n/following-sibling::*)` | **+49.1 %** | **+15.3 %** | 308,906 | 432,774 |
| the same without Dewey IDs | **+40.6 %** | **+9.8 %** | 170,287 | 175,515 |
| `count(/r/i/m/c/following-sibling::*)` | **+37.7 %** | **+15.0 %** | 472,625 | 598,881 |
| `insert json` into an object of 5 members | +0.06 % | +0.1 % | 10,976,478 | 10,981,223 |
| `insert json` into an object of 135 members | +2.0 % | +1.8 % | 10,425,083 | 10,473,458 |

## Inserting one object

The engine reads the names of all members before it applies an update, because two members of one name are an error now.
SirixDB then looks the new name up once more, in the writer, which can hold changes that the reader does not see. The released
engine had one walk over the members, so there is one more: about 10,700 instructions for each member with C1. An object of 5
members shows nothing of it, and a commit costs the rest.

The second walk cannot use the first one. The names come one by one through `name(position)`, which every reader of an object
uses, and the object does not learn what they are for. To keep them would cost an allocation for each member in all those
readers. Nothing that is stored says which names an object has
([REPEATED_NAMES.md](REPEATED_NAMES.md#an-object-that-spreads-over-more-pages-than-the-insert-changes)). It stays as it is.

## Following siblings from many nodes

Two nodes that follow each other in document order can have siblings in a different order if one parent is inside of the
other. The repaired engine therefore takes the parent of a start node and looks whether the next start node is in it. Until it
has an answer it holds the first sibling back. The cursor moves 12 times for each start node and not 6 times.

Two ways to make it cheaper were tried, and neither is in the code:

- **Keep the last parent.** It would never be used. The engine already asks once for all start nodes of one parent: for 200
  start nodes with 100 parents it asked 100 times, each time for another parent.
- **Read a Dewey ID only when it is asked for.** It saves 0.5 % of this query (23,890,518 to 23,767,260 instructions) and makes
  `count(/r/i/n/ancestor::*)` 1.5 % dearer, because the cursor has to go back to a node to read its ID.

The cost is in the moves, and the engine orders them. It could take the rule from the steps before: after a path of `child`
steps from one node, no parent of a result is inside of another one, and no start node has to be looked at.
