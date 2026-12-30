# Bug: a load changed the text of an XML document

- Fix / issue: branch `claude/sirixdb-xml-loading-precision-jbm52r`; the specification in the
  commit that adds this file, the repairs in the commits after it.
- Symptom: `<p>see <b>section 5</b> of</p><!--tail--><?audit done?>` was stored as
  `<p>see<b>section 5</b>of</p>`. No error was reported. A law, a contract or any other text with
  inline elements lost the spaces between its words on every load, and everything behind the root
  element.
- Trigger: any document with white space at an end of a text, or with a comment or processing
  instruction behind the root element.
- Root cause: `XmlShredder` cut the white space off both ends of every run of text, which was
  meant to remove indentation. A run inside a sentence looks the same as indentation to such a
  rule. Its loop ended at the end tag of the root element, although a document goes on to its end.
  The query functions load through Brackit's parser, whose default cuts texts and comments in the
  same way; adding to an existing database went through a parser for collections of elements that
  refuses anything beside the root. A copy of a document node took its first child for the document.
  Query results were written by Brackit's serializer, which prints only the root element of a
  document. Pretty printing, which the REST server always used, put line breaks into sentences.
- Second fault, found by loading damaged random documents: the string reader of `XmlShredder` turned
  its string into UTF-8 bytes and gave these to the parser, which then followed the encoding the
  document declares. `§ 5 für` in a string that declares ISO-8859-1 was stored as `Â§ 5 fÃ¼r`, and half
  of a surrogate pair as `?`. The REST update decoded every body as UTF-8 before the parser saw the
  declaration. Now a string is read by its characters and a body by its bytes.
- Why tests missed it: the rule was known and the tests were built around it. Test documents had no
  spaces at the ends of their texts, the generator of the random documents trimmed its own texts,
  and round trips compared two loads with each other, never the stored content with the document.
- Regression test: `XmlLoadContentTest` (91 of its 133 cases failed before), `XmlWriteContentTest`,
  `XmlContentPropertyTest`, `XmlQueryContentTest`, `XmlContentRestTest`, `XmlContentCommandTest` and
  `XmlContentToolTest`, for [JAPI-313](../../spec/JAPI-java-api.md#japi-313--a-load-keeps-the-content-of-an-xml-document),
  [JAPI-314](../../spec/JAPI-java-api.md#japi-314--writing-out-an-xml-document-keeps-its-content) and
  [REST-226](../../spec/REST-api.md#rest-226--the-content-of-an-xml-document-over-rest).
- Lesson: [compare what is stored with what was given, using a parser that is not the one under
  test](../LESSONS.md).
