# Bug: one XML text, two documents, and an open door

- Fix / issue: the commit that adds this file; requirement
  [JAPI-320](../../spec/JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition)
- Symptom: a document with a document type definition got attribute defaults and normalized values from
  `xn:load`, the shell and the store functions, and lost them without a message through the library,
  `xn:import`, REST and the command line. The first group also opened what the document named:
  `<!ENTITY e SYSTEM "file:///…">` stored the content of a file of the server, and an `http:` address
  was fetched. The second group stored a document with an external subset as if the subset were not there.
- Trigger: `<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]><p/>` through both groups;
  `xn:load('db','r','file:///in.xml')` of a document with an external entity.
- Root cause: two parsers, each with its own configuration. `XmlShredder` switched the support of
  definitions off, which protects and silently leaves content out. `XmlDocumentParser` and Brackit's
  `DocumentParser` left a SAX parser at its defaults, which applies definitions and opens everything.
  No requirement said what a load owes a document with a definition, so neither was a defect by itself.
- Why tests missed it: the differences were written down in `docs/XML_FIDELITY.md` as properties of the
  loaders. The tests for external entities covered the ways that refused every definition (REST queries,
  MCP), not the functions that a program or the shell calls. The common documents that all modules load
  (`XmlContent.documents`) had no definition.
- Regression test: `XmlDocumentTypeTest`, `XmlDocumentTypePropertyTest`, `XmlDocumentTypeQueryTest`,
  `XmlContentRestTest`, `ContentImportAuthorizationTest`, `XmlContentToolTest` and
  `XmlContentCommandTest`. On the old code 58 of 221 selected core tests, 21 of 178 in the query module,
  2 of 4 in MCP, 4 of 39 in the command line and 8 of 44 over REST failed. The refusals run with a file
  and a server that must not be asked.
- Lesson: an input format with an optional part needs one reader for all ways in, and the list of ways
  and the list of hostile documents belong in one place that every module runs. See
  [LESSONS](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
