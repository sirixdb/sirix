# Bug: a column of integers over XML holds the wrong number

- Fix / issue: case 32 of the [loss search](../../LOSS-SEARCH.md); TXN-916 item 4, FMT-312.
- Symptom: a projection with a column of integers holds 9007199254740992 for the text `9007199254740993`, and its flags say that the
  text is the plain form of that number.
- What is lost: nothing in the document. The index holds a wrong number. No XML query reads such an index yet.
- Trigger: a text that denotes 2^53 + 1 or its negative. A fraction that rounds to an integer (`4503599627370496.5`, `1e-400`) got that integer as well, but was
  marked as text in another form.
- Root cause: the text is cast to a double, and "integral" and "at most 2^53" were asked of the double. Rounding can only hide what is
  asked for.
- Repair: the digits are counted while they are read: an integer has no digit other than zero below the point. Two integers round to 2^53, and
  their last digit that is not zero tells them apart. No object and no second pass.
- How it was found: random XML histories with number texts at the limits (`XmlStory`), by comparing the sorted view of the index with a model
  that calculates in decimals.
- Since when: 2 January, with the rules for XML projections; not in main.
- Why tests missed it: the model of the tests cast to a double in the same way, and the tests of the format had 2^53 and 2^53 + 2, which are both
  doubles.
- Stored bytes: the layout is unchanged. For such texts the cell has no value and the column flag `0x01`.
- Regression test: `XmlProjectionFormatTest`, `XmlNumberTextTest`; the model calculates in decimals now.
- Lesson: ask for a limit before rounding ([lesson](../LESSONS.md), fragment `limit-asked-of-the-rounded-number`).
