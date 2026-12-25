---
kind: row
---
| The PR mutation job failed with "Unknown module" for a change to `bundles/sirix-gui`, a bundle the build does not include, because the guard against an unlisted new module also caught every bundle outside the build. | When a check refuses an unknown value, list the cases that reach that branch and give each its own outcome. Take the fact from the file that owns it (`settings.gradle` for what is built) rather than from a copy, and fail closed when that file cannot be read. | [Unbuilt bundles](postmortems/pr-mutation-unbuilt-bundles.md), `test_pr_mutation_not_built.py` |
