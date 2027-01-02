# Bug: a lookup of a short list allocates the state of long lists

- Fix / issue: found on 2027-01-02 by the allocation leg of the kit that compares packed gaps with the lists before, before any release had the form; repaired on the same branch.
- Symptom: a lookup of an index key with at most 64 node keys allocated 472 bytes in the object that gathers the chunks of a list, instead of 120. Results were right.
- Trigger: each lookup of a short list, the most frequent use of a secondary index.
- Root cause: the fields that a long list needs (its payload, its run under the cursor, its parts) were added to the object that every lookup creates. A field costs its bytes in each object, used or not.
- Why tests missed it: the allocation budgets of packed gaps covered long lists and commits. No budget named the lookup of a short list, because its code path had not changed.
- Regression test: `LongPostingListAllocationBudgetTest.lookupsOfShortListsPayNothingForLongOnes`, 472 bytes before and 120 after. `./gradlew :sirix-core:test --tests '*LongPostingListAllocationBudgetTest'`
- Lesson: [fields of a rare case](../lessons.d/lookup-of-a-short-list-paid-for-long-ones.md)
