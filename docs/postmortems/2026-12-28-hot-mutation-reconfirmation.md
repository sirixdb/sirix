# HOT suffix-address fix left mutation reviews unconfirmed

- Fix / issue: PR #1730, PIT changed-source mutation testing.
- Symptom: the mutation gate failed despite detecting all 165 changed-line mutants
  (164 killed and one timed out), with no survivors or uncovered mutants.
- Trigger: widening suffix-address arithmetic changed `HOTLeafPage.msdbWith` and
  `readKeyIntBE`, both of which already had reviewed boundary-mutant dispositions.
- Root cause: their `checked_at` records still named the earlier implementation.
  CONV-202 requires re-review whenever a disposition's method changes, including
  behavior-preserving arithmetic edits outside the mutated line.
- Review: for packed `msdbWith`, the extra loop iteration reads two zero-extended
  bytes and preserves the equal-key exception; for packed `readKeyIntBE`, reading
  the first tail word bytewise at the prefix boundary yields the same big-endian
  value. The raw paths now widen a u16 slot offset before adding two; that changes
  neither argument. Both records retain their exact mutant identities.
- Regression verification: run the real disposition consumer against the complete
  CI artifact with its census and compiled classes:
  `python3 .github/scripts/pr_mutation.py dispositions --check --base <base-commit> --report <artifact>/sirix-core/report/mutations.xml --census <artifact>/sirix-core/census.jsonl`.
  Before the correction it reports entries 40 and 41 as needing re-confirmation;
  after re-review they are censused off the diff and not judged, as CONV-202 requires.
  The complete local checker exits zero with 97 valid entries and no errors after
  compiling CLI and REST classes needed for static disposition checks.
  No new mutation status or runtime regression test is claimed for these unchanged lines.
- Lesson: [re-confirm method-level mutation reviews after arithmetic edits](../lessons.d/hot-mutation-reconfirmation.md).
