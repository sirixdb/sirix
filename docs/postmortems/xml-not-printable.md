# Bug: XML that an import dropped and XML that cannot be printed

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: an import dropped empty comments, so `<r>a<!---->b</r>` was stored as `<r>ab</r>`. The node API stored
  documents that no parser reads back: an element renamed to `a b` or to the empty name, a processing instruction with
  `?>` in its content, and a namespace URI with a control character. A refused namespace declaration left the cursor on
  the declaration that was there before. XML given as a string with `encoding='ISO-8859-1'` in its declaration was stored
  with other letters, and half a surrogate pair in it as `?`.
- Trigger: the calls named above.
- Root cause: the import treated a comment like a text, which it drops when it is empty. `setName` checked nothing, and
  `setValue` checked comments only. The check for processing instructions looked for `?>-` instead of `?>`.
  A string was encoded as UTF-8 and handed to the parser as bytes, and the parser believed the declaration.
- Why tests missed it: the inserts had tests for names that XML does not allow, the changes of a stored node had none,
  and no test compared the printed document with a model.
- Regression test: `XmlImportExactnessTest`, `XmlFidelityPropertyTest`.
- Lesson: see [the lesson](../LESSONS.md). What an insert refuses, a change has to refuse too.
