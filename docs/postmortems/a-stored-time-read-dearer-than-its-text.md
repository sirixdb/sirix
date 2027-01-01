# Bug: each way to read a stored time was dearer than on main, and a comparison made an array

- Fix / issue: `680ca7aee`; no issue. Requirement [FMT-263](../../spec/FMT-disk-format.md), paragraph *Reading a time*. In no release: it needs row pages in a store.
- Symptom: a text that is a point in time is stored as a number in a row page, and its characters are made when it is read. On a page that the cursor holds this took up to 20 % more instructions
  than main takes to copy the characters. The table of counts had one such operation, `time`, at 1.10, and said that all others were cheaper than on main. A comparison of an element
  of an array with a text allocated 40 bytes where main allocates nothing. No answer was wrong.
- Trigger: `getValue`, `getValueBytes`, `valueEquals` or `readFusedStringUtf8` on a value of one of the five time classes in a row page.
- Root cause: the code that makes the characters was written for the writer and the decoder, where it is a small part of the work, and the cursor used it as it was. Of 834 instructions for one
  string, 160 were the move. The rest had: the class of the value asked five times (is it a text, may it be a time, how long is it, which form, how long is it again); divisions by 86,400, 60 and 1,000 and by the divisor of the column;
  a string made from bytes of which the decoder of UTF-8 did not know that they are ASCII; three calls that the compiler did not take away, because the methods around them had grown above its limit of 325 bytes of bytecode; and for a comparison an
  array with all characters, of which the first eight are often enough to say no.
- Fix: the class is asked once; the divisions are multiplications with constants, which a test checks for every day of 9,999 years and every second of a day; the three forms with seconds share one method; a comparison looks at the bytes as they are made. A move on a page of rows goes
  one call less, which helps every read. The stored bytes are the same, and nothing is kept between reads.
- Why tests missed it: the counting program read times in one way, `getValue` of an object field in one form, and nothing compared the other ways with main. The allocation test of comparisons had texts only.
- Regression test: `RowReadAllocationBudgetTest.aCursorThatComparesTimesOnAPageOfRowsAllocatesNothing` (6.1 MB before, 0 after) and `TimestampTextConformanceTest.bothEndsOfEveryDay`. Instructions are not asserted in a test, because
  they depend on the compiler; `RowValueCounts` counts every way to read each form, against main too.
- Lesson: see [LESSONS](../LESSONS.md); its text is in `docs/lessons.d/a-stored-time-read-dearer-than-its-text.md`.
