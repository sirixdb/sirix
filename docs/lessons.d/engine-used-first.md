---
kind: row
---
| Two libraries registered a function of one name, and the one that was loaded first was called; the order of the tests hid it. | Do not let a result depend on the order in which classes are loaded; test it in a child process with the other order. | [Engine used first](postmortems/engine-used-first.md), `EngineUsedFirstTest` |
