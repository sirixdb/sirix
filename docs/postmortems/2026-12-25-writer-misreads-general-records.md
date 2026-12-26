# Bug: a write transaction misread long strings that are stored in the general form

- Fix / issue: no issue. Requirement:
  [TXN-202](../../spec/TXN-transactions-durability.md#txn-202--private-uncommitted-changes).
- Symptom: a write transaction that moved to a string of about 1,000 bytes saw a wrong parent, wrong
  siblings and a wrong value, or failed with `NegativeArraySizeException`. A change made from there, such
  as removing the node, stored the wrong links. Read-only transactions read the same node correctly.
- Trigger: any versioning type and the default settings. The page has to be one the transaction already
  works on, for example after a flush ahead of the commit.
- Root cause: a page stores a record in one of two inline forms. The form with a table of offsets can be
  read in place. If it is longer than 1,023 bytes and the general form is not, the page stores the
  general form and marks the slot with kind 0. The two readers check for kind 0 and read such a record
  as a whole. `bindWritePageSlot`, the shortcut for the pages of a write transaction, did not. It read
  the first bytes of the general form as offsets.
- Why tests missed it: values were short, or far above the limit. Only a narrow band of
  lengths uses the general form.
- Regression test: `./gradlew :sirix-core:test --tests '*WriterReadsEveryRecordFormTest'`, 8 cases for
  JSON and XML under the four versioning types. All fail before the change.
- Lesson: see [Lessons](../LESSONS.md). Every reader of a slot checks its form first, and tests cover
  each length around a limit.

## Resources written before the change

A node that a transaction removed or moved after misreading it can have left wrong sibling links in the
revisions committed since. Earlier revisions are not damaged.
