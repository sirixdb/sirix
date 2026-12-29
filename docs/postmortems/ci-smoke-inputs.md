# Smoke checks depended on an unrelated Gradle classifier

- Fix for CONV-501 in [ci_scope.py](../../.github/scripts/ci_scope.py).
- In the rule test with only module dependencies, changing `tests/release/free-port.sh` alone
  skipped the REST job. The same happened to the release smoke script, its jar helper and both
  native executable checks.
- In the repository, the scanner treats the core jar classifier `tests` as a directory. This
  happens to select the jobs for all five inputs. Renaming that classifier would lose coverage.
- The module scan reads Gradle and source literals. Smoke inputs enter through workflow steps
  and shell sourcing, so the consuming jobs now name them directly.
- Run `python3 -m unittest discover -s .github/scripts/tests -p test_ci_scope.py -k smoke_test_inputs`.
  All five cases failed before declaring the inputs on their jobs and passed afterwards.
- [Lesson](../LESSONS.md) — follow shell calls and sourced files when checking a workflow's inputs.
