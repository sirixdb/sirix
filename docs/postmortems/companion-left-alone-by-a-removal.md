# Bug: an interrupted removal leaves a companion that blocks the name

- Fix / issue: case 30 of the [loss search](../../LOSS-SEARCH.md); TXN-616, TXN-407, clauses 6 and 11.
- Symptom: after a crash in `removeResource`, storing a resource of the same name as one step ends with `Could not move resource ...
  $derived`. If a second crash comes after the record of that store was written, every opening of the database ends with the same error.
- What is lost: no stored byte. But no resource of the database can be reached.
- Trigger: a resource with temporal aggregates, whose hidden companion `<name>$derived` exists; a process that ends between the two
  renames of its removal; then `beginResourceCreation` for that name, with temporal aggregates declared before it is published. No function of the product
  declares them there, so only programs which use the interface can meet it. For all others the old sums stay on the disk.
- Root cause: two directories belong together and cannot leave in one step. `removeResource` took the resource first. What is left
  then, a companion without a resource, has no owner: no opening looks for it, and a publication relies on the name being free. The
  removals of staged, superseded and in-memory resources always took the companion first.
- Repair: the companion goes first. A crash in between leaves the resource, which is complete and makes its companion again. The number of
  renames and barriers is the same. A refusal or a failure that concerns the companion now comes while the resource is still there.
- How it was found: random histories of whole resources with power losses (`ResourceLossSearch`), written for the first place on the list
  of what the search did not reach.
- Since when: the order is as old as the companion. The harm came with the store that adds resources in one step (TXN-407).
- Why tests missed it: the crash tests of TXN-616 remove resources without a companion, those of TXN-407 start in a clean directory. The first
  assessment of this search was wrong as well: it asked whether answers become wrong, and not what else uses the name.
- Stored bytes: the form is unchanged.
- Regression test: `ResourceRemovalCrashTest`: a crash after each barrier of the removal, a second one after each barrier of the store
  that follows, and a failure of each rename.
- Lesson: of two things that leave one after the other, the one that can be made again goes first ([lesson](../LESSONS.md), fragment
  `companion-left-alone-by-a-removal`).
