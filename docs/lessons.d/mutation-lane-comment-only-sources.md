---
kind: row
---
| A comment-only edit selected 23 unrelated test classes and pushed a mutation run past its deadline, because "the file is in the diff" stood in for "the program changed"; separately, a mutant limit was reported broken after a run in a scratch clone whose build script predated the limit. | Decide what to analyse from a comparison of the program (its tokens), let every doubt count as a change, and list what was left out. Before reporting a setting as ignored, check that the checkout that ran contains the code reading it: Gradle accepts an unknown `-P` property silently. | [Comment-only selection](postmortems/pr-mutation-comment-only-selection.md), `test_pr_mutation_comment_only.py` |
