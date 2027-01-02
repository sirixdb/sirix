# Bug: a long column of an XML projection holds the double next to the number

- Fix / issue: first finding of the loss search over XML in the row form (its list there ends at case 28); TXN-916 clause 4,
  FMT-312.
- Symptom: the text `9007199254740993` (2^53 + 1) in a field of type long is stored as 9007199254740992, and the column says
  that the text is the plain form of its number. Specified is: an integer above 2^53 in magnitude is present without a value.
  In the same way `4503599627370496.5` became 4503599627370496, `0.99999999999999999999` became 1 and `1e-400` became 0.
  The sorted view put such a row in the place of the wrong number.
- What is lost: nothing of the document; each text is as it was given. The index holds a wrong value. Who reads the
  classes of `io.sirix.index.projection` gets it, no query does.
- Trigger: a number with more than 15 digits, or one below the smallest double, whose nearest double is an integer up to 2^53.
  Smallest example: `<r><e><n>9007199254740993</n></e></r>` with a projection index over `/r/e` and its long field `/r/e/n`.
  Every versioning type, rows and slots, built before or after the load.
- Root cause: `XmlNumberText` reads the text into a double and asks the double whether it is an integer of at most 2^53. For
  these texts the double is one and the number is none.
- Repair: the reader remembers whether the double is the number itself. With up to 15 digits it is, if it is an integer; for
  more digits the two are compared exactly, and only if the double is a candidate. Found beside it: a double column said
  of a number like 0.00…01 with 400 zeros that its value, 0, gives back the text. Such a number is not in plain form now.
- How it was found: a history whose expectation calculates with exact numbers (seed 70000115, shortened from 288 steps to 2).
- Since when: with the XML projections of 2 January; main does not have this class.
- Why tests missed it: the test had the text `9007199254740993` and a case `BEYOND_DOUBLE`. Its expectation used
  `Double.parseDouble` as well and so made the same error.
- Cost: none for numbers of up to 15 digits. Longer ones were given to `Double.parseDouble` as a string before, and candidates
  are compared as decimals now.
- Stored bytes: of a projection index over XML with such a text in a long column, one flag bit and the cell; nothing else.
- Regression test: `XmlNumberTextTest.valueAndPlainForm` and `numbersNextToZero`, `ProjectionIndexXmlRowsTest` case
  `BEYOND_DOUBLE`; eleven cases failed before.
- Lesson: an expectation must not take the same short cut as the code ([lesson](../LESSONS.md), fragment
  `xml-long-column-next-double`).
