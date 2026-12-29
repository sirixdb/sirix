# Bug: a number beside texts compressed with FSST was stored with foreign bytes

- Fix / issue: the commit that adds this file; no issue. Requirements
  [FMT-263](../../spec/FMT-disk-format.md), which gives back the bytes of every record, and FMT-273. In no release: it needs row pages in a store. The
  branch of the writer (`claude/row-form-writer-3rk4ar`, `4b4aaee0` and before) has it.
- Symptom: a commit failed with `IndexOutOfBoundsException`, or it succeeded and the page could not be read afterwards: "the bytes of a number are not one
  number". **The second one loses committed data.** A wrong number that looks like a right one was not seen, and nothing would have refused it.
- Trigger: a page of a resource with `StringCompressionType.FSST` whose page has a symbol table, takes the row form, and has a number that is stored as
  its bytes: a decimal, a float, or a whole number of more than 64 bits.
- Root cause: `RowRecords` gives the encoder one memory with the bytes of all texts, and a place in it for each value. Without a symbol table this memory is the
  page. With one it is an array with the texts before their compression, but `readNumber` still gave the place in the page. Whether the place was inside the array
  decided between the two symptoms.
- Fix: numbers of such a page are copied into the array behind the texts. No object is allocated for it.
- Why tests missed it: every test of rows with FSST had texts only. The tests of numbers and the random histories had no compression. The full page property of main has both, with
  40 random stores for each run, and had not drawn the combination before.
- Regression test: `RowFormChoiceConformanceTest.numbersOfAPageWithASymbolTableAreAsTheyWere`, once for each symptom; both failed before the fix. The histories against the
  model have resources with FSST now, in which sentences stand beside numbers of every kind.
- Lesson: see [LESSONS](../LESSONS.md); its text is in `docs/lessons.d/row-page-number-among-compressed-texts.md`.
