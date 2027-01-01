# Bug: lane ownership checked through source text

- Symptom: the rebalance test could pass with unused filter declarations and reject a
  behavior-preserving refactor; the compiled-class check accepted a complementary but wrong split.
- Trigger: move the axis tree back to the cross-platform non-index lane while retaining
  disjoint, complete filters.
- Root cause: package ownership under CONV-504 was asserted against source spelling rather
  than executable selection. Completeness alone does not establish the required owner.
- Why tests missed it: the Python test parsed Gradle source; the Gradle verifier checked
  only nonempty lanes and exactly one owner, with no independent expected owner.
- Regression test: `:sirix-core:verifyCoreTestLanes` checks each compiled class against
  CONV-504 ownership, independently of selection filters. The negative control removes axis
  from the shared selection list, then restores it for the passing check.
- Lesson: validate required ownership as well as partition completeness through the actual
  consumer; see [lessons](../LESSONS.md).
