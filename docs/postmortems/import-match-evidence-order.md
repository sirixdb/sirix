# Bug: weaker evidence displaced the best import match

- Symptom: the best normalized text match was discarded behind four larger overlaps; a renamed
  child hid the only remaining child of a name; unique short subtrees lost their keys to position.
- Root causes: the candidate cutoff used unnormalized overlap, unmatched lists survived a matching
  transition unchanged, and the global equality step excluded small subtrees before fallbacks.
- Fix: rank proposal overlap relative to both word weights, with deterministic position ties;
  refresh unmatched lists at the shared name-counting boundary; look for unique subtrees of any
  size once globally after sibling content evidence and before name and position fallbacks.
  Uniqueness counts the entire document, including nodes already matched. JSON member names,
  different-ID constraints and the single-edit rule retain priority.
- Why tests missed it: the similarity oracle used at most four old candidates, renamed children
  were not combined with a moved parent and a remaining namesake, and the identity property only
  covered significant subtrees.
- Regression tests: `ImportIdentityConformanceTest.normalizedSimilarityKeepsTheBestOfFiveCandidates`,
  `aRenamedChildDoesNotHideTheOnlyRemainingChildOfAName`,
  `aUniqueSmallSubtreeKeepsItsKeyBeforePositionIsUsed`, and
  `aSingleChangedValueKeepsItsContextWhenAnEqualSmallValueExistsElsewhere` exercise public imports.
  `ImportIdentityPropertyTest.uniquePartsOfAnySizeKeepTheirKeysAcrossNewWrappers` covers generated
  unique short and long parts in XML and JSON. Oracles are JAPI-309 node identity and JAPI-310's
  literal target document; the fixture also checks the old revision remains unchanged.
- Verification: the original `SimilarPairs` and `TreeMatcher` from `ef75fb152` failed all five
  concrete regression cases (XML and JSON candidate selection, XML and JSON small-subtree
  identity, and the remaining namesake), exit 1. Restoring the fixes passed 257 test/property
  entries without failures or skips, exit 0, including the identity and single-edit properties,
  similarity oracle, matcher examples, import work budgets and clean-JVM import allocation budget.
  The runs were sequential in a focused Gradle `Test` task with the standard JVM options;
  local logs are `.gradle/review-evidence/before.log` and `.gradle/review-evidence/after.log`.
  The equivalent standard test selection is:

  ```sh
  ./gradlew :sirix-core:test --tests '*ImportIdentityConformanceTest' --tests '*ImportIdentityPropertyTest' --tests '*ImportSingleEditPropertyTest' --tests '*SimilarPairsPropertyTest' --tests '*TreeMatcherTest' --tests '*ImportWorkBudgetTest'
  ./gradlew :sirix-core:zeroAllocationBudgetTest --tests '*ImportAllocationBudgetTest'
  ```
- Contract change: unique small subtrees now precede name and position fallbacks; no existing test
  expectations were relaxed. Content evidence among matched parents and the single-edit rule
  still take precedence. A disappearing short value that reappears elsewhere otherwise counts as
  moved. The loader's existing whitespace and trailing-node limits are stated in JAPI-310;
  the loader is unchanged.
- Lesson: rank and consume evidence consistently across bounded candidate selection and matching
  transitions; see [the lesson fragment](../lessons.d/import-match-evidence-order.md), collected
  into [LESSONS.md](../LESSONS.md).
