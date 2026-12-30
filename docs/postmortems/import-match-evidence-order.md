# Bug: weaker evidence displaced the best import match

- Symptom: the best normalized text match was discarded behind four larger overlaps; a renamed
  child hid the only remaining child of a name; unique short subtrees lost their keys to position.
- Root causes: the candidate cutoff used unnormalized overlap, unmatched lists survived a matching
  transition unchanged, and the global equality step excluded small subtrees before fallbacks.
- Repeated-word root cause: the first normalized repair still counted the cross-product of
  repeated word occurrences, then clamped it. That upper bound ranked four `court court` texts
  ahead of `court person duty` for `court person`, although their true similarities are 0.5 and
  0.8. It also treated one node with many repetitions as many nodes for the common-word cutoff.
- Fix: merge equal word/node postings and retain multiplicities in a reused primitive array.
  Visit each new word's run once and score its weight times the smaller occurrence count,
  including in the rarest-common-word fallback. Rank that overlap relative to both word weights
  without clamping or rounding, with deterministic position ties;
  refresh unmatched lists at the shared name-counting boundary; look for unique subtrees of any
  size once globally after sibling content evidence and before name and position fallbacks.
  Uniqueness counts the entire document, including nodes already matched. JSON member names,
  different-ID constraints and the single-edit rule retain priority.
- Why tests missed it: the similarity oracle used at most four old candidates, renamed children
  were not combined with a moved parent and a remaining namesake, and the identity property only
  covered significant subtrees. The normalized repair lacked an oracle with more than four
  stored candidates containing repeated words.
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
  The runs were sequential in a focused Gradle `Test` task with the standard JVM options.
  The equivalent standard test selection is:

  ```sh
  ./gradlew :sirix-core:test --tests '*ImportIdentityConformanceTest' --tests '*ImportIdentityPropertyTest' --tests '*ImportSingleEditPropertyTest' --tests '*SimilarPairsPropertyTest' --tests '*TreeMatcherTest' --tests '*ImportWorkBudgetTest'
  ./gradlew :sirix-core:zeroAllocationBudgetTest --tests '*ImportAllocationBudgetTest'
  ```
- Repeated-word regressions: `repeatedWordsDoNotDisplaceTheMostSimilarCandidate` imports the
  reported five texts in XML and JSON; `aWordRepeatedInOneTextIsNotCommonAcrossManyNodes` checks
  a word repeated more than 64 times. The independent exhaustive multiset oracle in
  `SimilarPairsPropertyTest.theBestSinglePartnerAmongRepeatedWordTextsMatchesTheExhaustiveOracle`
  compares one new text against up to 40 stored texts and chooses the first maximum, including
  ties. All words are below the node-frequency cutoff in that property. Candidate selection still
  omits words shared by very many nodes, unless every shared word is common; that is the price
  of bounded posting work. No per-node or per-pair object is added, and exact comparisons remain
  limited to four candidates per new node.
- Repeated-word verification: the original scorer from `b0a2fbb793` failed all four new public
  import cases, exit 1. With the multiplicity fix, 259 test/property entries passed with no
  failures or skips, exit 0: the import identity conformance tests, similarity properties and
  examples (including 160 generated single-partner oracle cases), matcher tests, import work
  budgets and clean-JVM import allocation budget. Bounds were unchanged. The focused runs were
  sequential; the standard test selection is:

  ```sh
  ./gradlew :sirix-core:test --tests '*ImportIdentityConformanceTest' --tests '*SimilarPairsPropertyTest' --tests '*TreeMatcherTest' --tests '*ImportWorkBudgetTest'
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

- Near-tie ordering: final similarity scores at scale 2^20 collapsed distinct long-text fractions
  into ties after candidate selection was already correct. Scale 2^30 distinguishes every share
  under the 4,096-word and maximum word-weight bounds; a static check ties the scale to those
  bounds. Numerator arithmetic and packed sort keys remain within `long`. The XML/JSON regression
  `nearlyEqualSimilaritiesKeepTheMoreSimilarNodesHistory` checks the reported 2,000-word target;
  `longNearlyTiedTextsFollowTheExactFractionOracle` varies long near-ties against exhaustive
  multiset fractions compared by integer cross-products. Threshold semantics are unchanged.
  Both public cases failed with the original scorer from `2daca8f426` (exit 1). The fixed focused
  run passed 262 test/property entries with no failures or skips (exit 0), including 30 generated
  long near-ties, existing exact-threshold checks, matcher tests, and unchanged import work and
  allocation budgets. Counterfactual and fixed builds and test runs were sequential.
