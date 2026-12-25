# Bug: an equal JSON number in another class was a change

- Fix / issue: [#1555](https://github.com/sirixdb/sirix/issues/1555); requirement [JAPI-307](../../spec/JAPI-java-api.md#japi-307--equal-json-numbers)
- Symptom: `setNumberValue(1.0)` or `1.00` on a node that holds the integer 1 was reported as an update by every comparison. `setNumberValue(1L)` was reported by the diff-annotated read and not by the flat diffs, so two routes gave two answers for one pair of revisions.
- Trigger: `[7]`, commit, `setNumberValue(1)`, commit, `setNumberValue(1.0d)`, commit; compare revisions 2 and 3.
- Root cause: the comparisons had two notions of equality. The traversal of the flat diff and the diff-annotated read used `Number.equals`, which compares the Java class and the scale; the serializer of the flat diff compared the served texts. The specification said "equal value" and never said when two numbers are equal.
- Why tests missed it: every test compared numbers that came from the shredder, which picks one class per literal. No history stored one number in two classes.
- Regression test: `EqualNumberDiffTest`, `JsonNumberSameValueTest`; both properties of `JsonDiffReplayPropertyTest` and `DiffReadModelPropertyTest` edit with equal numbers of several classes. `./gradlew :sirix-core:test --tests '*EqualNumberDiffTest'` fails on main and passes after the fix.
- Lesson: [LESSONS.md](../LESSONS.md): state equality once in the specification and give it one owner in the code.
