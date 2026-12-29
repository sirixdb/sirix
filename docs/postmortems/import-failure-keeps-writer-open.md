# Bug: a failed `xn:import` kept the resource locked for every later writer

- Fix / issue: found while the same fault was repaired for JSON on another branch; fixed by the pull
  request that adds this file.
- Symptom: if the commit of `xn:import` failed, for example because the disk was full, the function
  reported the failure, and every later import or update of the resource was refused because a write
  transaction was running. Only a restart helped. The data was not damaged: nothing was committed.
- Trigger: one failed write, before or after a page was written or before the record of the revision
  was. `ImportCommitFailureTest` fails each of the 21 calls of a small import once.
- Root cause: `FMSE.close` commits. When that fails, the writer keeps its edits so that its owner can
  roll back or try again (TXN-305), and its plain `close` refuses to drop them. The import closed the
  writer with try-with-resources, so this refusal was only added to the first failure, and the writer
  stayed open. The function works on the session that the store shares between all callers, so no
  session was closed that would have ended the writer.
- Fix: `FMSEImport.importStaged` owns the writer, and aborts it on any failure. The first failure is
  reported, with a failure of the abort in it. `xn:import` and `FMSEImport.xmlDataImport` use it.
- Why tests missed it: a failing import was tested with a broken document, which fails before there is
  a writer. No test failed a commit and then used the resource again.
- Neighbours checked:

  | Place | Result |
  | --- | --- |
  | `FMSEImport.xmlDataImport` | not affected: it opens the database itself, and the end of its session ends the writer. It uses the repaired method now |
  | `jn:import` | the same; repaired on the branch `claude/stranger-first-hour-t9w11z`, not here |
  | REST, shell, MCP | call `xn:import` |
  | `WikipediaImport` | its writer is a field, and closed only after a success; a program that ends with the failure. Not repaired |
  | Query functions that create or drop an index, updates of nodes | begin writers in the same way. Not looked at in detail, not repaired; worth a look of their own |

- Unknown outcome: if the writer fails after the record of the revision is written, nobody knows
  whether the revision is there (TXN-705). The import then leaves no writer open, and the revision is
  there as a whole or not at all, which is tested. That the resource must refuse writes until it was
  opened again is a planned part of TXN-705 and not built here.
- Regression test: `ImportCommitFailureTest` in `sirix-query` and in `sirix-core`. Before the repair, 4
  of the 14 operations failed with "a write transaction is open".

  ```sh
  ./gradlew :sirix-query:test --tests '*xml.io.ImportCommitFailureTest'
  ./gradlew :sirix-core:test --tests '*importing.ImportCommitFailureTest'
  ```

- Lesson: who begins a writer on a shared session aborts it when anything fails; a plain close is for
  success. The permanent destination is [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/import-failure-keeps-writer-open.md).
