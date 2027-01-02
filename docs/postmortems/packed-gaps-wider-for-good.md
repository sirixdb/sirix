# Bug: a block of packed gaps stays wide for good

- Fix / issue: found on 2027-01-02 by the kit that compares commits before and after packed gaps, before any release had the form; repaired on the same branch.
- Symptom: a list of equal gaps, such as the path or name list of a field that every record has, grew from 523 to 4,033 bytes while values
  were updated, although its keys stayed the same. After 1,000 commits of one update each, a commit wrote 4.7 % more bytes than with the lists before packed gaps. No key was wrong.
- Trigger: an update takes the key of a value out of a list and puts it back. When the two changes fall into different folds, the first one leaves a joined gap.
- Root cause: FMT-290 said that a changed block keeps its least gap and its width where the new gaps fit. The joined gap needed a wider block. When the key came
  back the gaps fitted into that width, so the block stayed wide, and nothing ever packed it again. A change that is taken back was not taken back in the bytes.
- Why tests missed it: the model of the property tests followed the same sentence, so it agreed byte for byte. The bytes of a commit had been measured with lists of random gaps, whose blocks are as wide
  as they can become, and with an index that had no list of equal gaps.
- Regression test: `PackedGapsPropertyTest.anOrdinalThatComesBackLeavesTheList` (an ordinal that is removed and added again leaves the bytes that were there), with `oneChangeOfABlock`, `changesOfBlocksOfAnySize` and
  `PackedGapsConformanceTest.aBlockHasTheWidthThatItsGapsNeed` for the new rule; all four fail before the repair. `./gradlew :sirix-core:test --tests '*PackedGaps*Test'`
- Lesson: [a form that is changed in place](../lessons.d/packed-gaps-wider-for-good.md)
