# Bug: a bundle outside the build failed the PR mutation job

- Fix / issue: branch `claude/mutation-job-bundle-validation-ow3vd5`; requirement clause *Sources
  outside the build* of
  [CONV-205](../../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope).
- Symptom: a pull request that changed a main source under `bundles/sirix-gui` or
  `bundles/sirix-distributed` got a red `PIT changed-source mutation testing` check with
  `ValueError: Unknown module for changed source`. The contributor's change was fine; the lane's
  script failed.
- Trigger: any added or modified `src/main/java` or `src/main/kotlin` file under a `bundles/`
  directory that `settings.gradle` does not include (`sirix-gui`, `sirix-distributed`, `sirix-fs`,
  `sirix-jax-rx`, `sirix-saxon`).
- Root cause: `select_sources` knew two kinds of bundle directory, those in its `MODULES` table and
  everything else, and refused everything else. That refusal exists so that a new built module
  cannot go unmeasured without a word. A bundle the build does not include was never meant to be
  measured, yet it landed in the same "everything else" branch, because the script never asked the
  build which bundles it compiles.
- Fix: a source outside `MODULES` is judged against the `projectDir` assignments of
  `settings.gradle`, comments ignored. A bundle no assignment names is not built: its sources are
  listed in `selection.json`, `results.json` and the summary and are not mutated. A built bundle
  outside `MODULES`, and a `settings.gradle` that cannot be read or names no bundle, still fail.
- Why tests missed it: the selection test checked that a made-up `bundles/new-module` is refused,
  which is right for a built module, and no requirement said what a bundle outside the build is.
  No fixture distinguished built from unbuilt bundles.
- Regression test: `.github/scripts/tests/test_pr_mutation_not_built.py`, derived from the CONV-205
  clause, over real Git histories. Before the fix 10 of its 11 tests fail; the one that passes asserts
  that a built bundle outside `MODULES` still fails, which is unchanged behaviour. After the fix all
  11 pass. Run: `python3 -B -m unittest discover -s .github/scripts/tests -p 'test_pr_mutation_not_built.py'`.
- Lesson: when a script refuses an unknown value, check whether two different cases share that
  branch, and ask the file that owns the fact (here `settings.gradle`) instead of keeping a copy of
  it. See [Lessons](../LESSONS.md).
