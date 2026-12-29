# Bug: work-budget commands could change without running their probe

- Fix / issue: CONV-501; the executable budget probe in the TestQuery job.
- Symptom: changing only the documented budget selectors skipped the job that validates them.
- Trigger: remove the IndexedArrayPositionTest selector from docs/VERIFICATION.md in a pull request.
- Root cause: the probe consumed four repository files outside its module dependency graph, but
  TestQuery did not declare them as direct inputs. Text and tooling classification then excluded it.
- Why tests missed it: the selection test explicitly treated VERIFICATION.md as ordinary prose;
  the catalogue agreement check did not execute the documented selection.
- Regression: RuleTest.test_work_budget_probe_inputs_select_the_consuming_job_in_isolation checks
  each input separately and retains an unrelated document control. The budget probe regression
  executes a controlled Gradle boundary that emits JUnit selection evidence and rejects omission
  of the independently declared IndexedArrayPositionTest budget.
- Lesson: when adding an executable check, declare every direct input on its consuming job,
  including documents that carry commands; see [the lesson fragment](../lessons.d/work-budget-probe-inputs.md).

## Focused verification

The new selection regression failed on the starting revision for all four isolated inputs, then
passed with the declarations. All 52 CI-scope and work-budget-probe tests passed. Four runtime
mutations, each omitting one declared input, were detected by that behaviour regression.
Verification logs are in `build/review-inputs/verification.log` and
`build/review-inputs/mutations.log`; the latter changes only in-memory job definitions.
