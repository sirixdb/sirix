# Two checks failed after changing projection order labels

## Physical forms in the store corpus (FMT-405)

The [storage check](https://github.com/sirixdb/sirix/actions/runs/52553188171/job/162604544477)
found no front-coded labels in `json-projection-of-inserts`. Three batches of 50 random inserts
had produced that encoding before the change. The new writer could give those batches evenly
spaced labels. A scan found only the synthesized marker. Checking document order and projection
values cannot distinguish two encodings of the same rows.

The member now commits each of 16 splits of the first gap separately. The initial run uses
synthesized labels and later revisions use front coding. The inventory records both forms.
`FrozenStoreCorpusConformanceTest.everyMemberHoldsWhatTheInventorySays` failed before this change
and passed after it. Run the class with
`./gradlew :sirix-core:test --tests '*FrozenStoreCorpusConformanceTest'` to check the markers,
answers and repeatability together.

## Divided mutation analysis (CONV-207)

The [mutation judge](https://github.com/sirixdb/sirix/actions/runs/52553188171/job/162620787869)
flagged 29 mutants. Each appeared in the restriction censuses of two of the three parts.
The third owned the line and neither excluded nor reported that identity. For example, replacing
a return value of zero with zero can disappear under PIT's later equivalence filter. The judge
treated removal by any part as removal by every part. The test double always reported a mutant
once its line passed the restriction, so the two stages never differed in the tests.

The judge now intersects the censuses within each module and excludes measured and
compiler-generated mutants. A separate check rejects an empty owner report if another part saw
a mutant on one of its lines. A part with only filtered equivalents can therefore fail too.
There is no way to distinguish it from a lost report with this evidence.

Run `python3 -m unittest discover -s .github/scripts/tests -p test_pr_mutation_parts.py`.
Before the fix, the divided verdict failed while the undivided verdict passed for a filtered
equivalent alongside a measured mutant. Both now pass. The tests also reject a missing or empty
report, an assignment gap and a restriction that removed a mutant on its own line. Replaying all
three jobs kept all 467 measured mutants and cleared the 29 false alarms.

See [the lessons](../LESSONS.md) for both checks.
