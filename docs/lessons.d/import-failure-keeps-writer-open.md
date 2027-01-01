---
kind: row
---
| A commit failed inside try-with-resources. The writer refused the plain close because its edits were pending, the refusal was only a suppressed failure, and the writer stayed open on a session that all callers share. | Who begins a writer on a shared session aborts it on any failure. Fail each file operation of a commit once, then use the resource again. | [Import failure keeps the writer open](postmortems/import-failure-keeps-writer-open.md), `ImportCommitFailureTest` |
