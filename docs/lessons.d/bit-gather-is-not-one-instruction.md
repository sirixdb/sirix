---
kind: row
---
| The first HOT leaf key columns kept exactly the differing bits and read them with `Long.compress` and `Long.expand`. The class library documents them as intrinsics, but the JDK here ran them as loops, and lookups and scans became slower than before although the leaf was smaller. | Look at the compiled code of the JVM in use before a layout depends on an instruction, and compare whole lookups and scans with main before the layout is written into fixtures. Then keep the code of a read small enough to be inlined. | [HOT leaf sections, choice 1](HOT_LEAF_SECTIONS.md#open-choices), `HOTLeafPostingBenchmark`, `HOTLeafSectionsPropertyTest.aWordStoresAtMostTwoRunsOfBits` |
