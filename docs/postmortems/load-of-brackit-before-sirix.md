# Bug: `jn:load` is Brackit's function after a plain Brackit query

- Fix / issue: QRY-817; found by the test suites of the [second round of joined repairs](../JOINED_REPAIRS.md#tests).
- Symptom: `jn:load('db',(),('a.json','b.json'))` is refused with `XPTY0004: Item of invalid atomic type in typed sequence
  (expected xs:boolean)`. No data is written or changed, and every later call in the process fails the same way.
- Trigger: before the first `SirixCompileChain`, the process runs a plain Brackit query, meets an error in Brackit's JSON
  parser, or reads a constant of `JSONFun`. That is a program with Sirix as a library: the server, the shell, the command
  line and the MCP server use none of these outside a query, and so make the chain first.
- Root cause: Brackit keeps one table of functions for the process and calls the first one with the name and the number of
  arguments. Its `JSONFun` and Sirix's `JNFun` both register `jn:load` with three arguments, each when its class is first
  used. `SirixCompileChain` registers Sirix's first and then Brackit's, which has no effect on a class that was used before.
- Repair: once all functions are in the table, those of Brackit go behind the others of their name. It runs once in a
  process. `jn:load` with three arguments is the only function that both have.
- Since when: `main` at 622ca44054 has the fault.
- Why tests missed it: a run of the whole module began with a class that makes a chain. Only another division of the classes
  over the processes put `DiffTest`, which reads the error code, before the tests of `jn:load`.
- Regression test: `FunctionPrecedenceTest`, one process for each beginning; two of its three cases fail before, all pass after.
- Lesson: an order that static initialization makes is an accident ([lesson](../LESSONS.md), fragment
  `load-of-brackit-before-sirix`).
