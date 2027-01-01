# Bug: an update without a document returns 500

- Symptom: A JSON or XML update without a body returns 500 instead of the 400 required by REST-231.
- Trigger: POST to an existing resource with a document Content-Type and a zero-length body.
- Root cause: Vert.x may return null for the buffer of an empty request body. The shared update handler assumed a non-null buffer and threw before the parser or writer was reached.
- Why tests missed it: The previous parser checks assumed a body reached the parser. The existing refusal matrix found the missing-body case during local integration testing.
- Regression test: `RefusalStatusHttpTest.aBodyThatCannotBeParsedIsRefused` failed on three empty update requests. `anUpdateWithoutADocumentIsRefused` also tests absent bodies for both document formats and checks the histories and listing.
- Lesson: Validate the presence of a required body as a request invariant before opening the writer. See [LESSONS](../LESSONS.md).
