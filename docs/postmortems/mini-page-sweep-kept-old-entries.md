# Bug: a sweep of the mini pages left entries from before it

- Fix / issue: found by model checking the cache; `HOTMiniPageCache.invalidate` and `clear`.
  Requirement: [TXN-201](../../spec/TXN-transactions-durability.md#txn-201--snapshot-reads), which rests on
  the promise of the class that a sweep leaves nothing older than itself.
- Symptom: after a sweep the cache still serves entries it held before. No wrong answer is known: a page
  is stored under its place in the file, and what is stored there does not change until a truncation
  gives the place to another page. The sweep exists for exactly that case. Never reported from use.
- Trigger: a lookup misses in a mini page while the caches of its resource are swept.
- Root cause: the sweep raises the generation of every stripe under the stripe's lock and removes the
  pages after that, without the lock. A lookup that starts in between holds the new generation, so its
  admission is accepted. It finds the old page still mapped, copies it with one entry more and publishes
  the copy after the sweep has removed the original. The invariant is: an accepted admission extends no
  page the sweep has yet to remove.
- Why tests missed it: the tests let an admission begin before the sweep, which the generation rejects.
  None began one between the two steps.
- Regression test: `HOTMiniPageSweepRaceTest` in `:sirix-core:test`. Before the fix it fails within a few
  sweeps; fixed, 5,000 sweeps pass.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/mini-page-sweep-kept-old-entries.md).

The sweep now removes each page under the lock of its stripe, as the removal of a single page always did.
`clear` is a sweep over all pages. A lookup that hits does no more than before: it takes no stripe lock.
