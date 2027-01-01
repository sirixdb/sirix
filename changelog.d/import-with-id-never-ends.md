---
section: Fixed
---
- **An import ends and holds exactly the new document (JAPI-310).** An XML import that matched by an id
  attribute never ended. XML imports with or without an id could fail with an `IllegalStateException`
  or lose comments, processing instructions, namespace declarations and prefixes. Older revisions were
  not affected; a revision made by such an import can lack those nodes, and importing the document
  again adds them. `XmlNodeTrx.setName` stores a name that differs in its prefix alone.
  `FMSEImport.xmlDataImport` and `JsonFMSEImport.jsonDataImport` pass every failure on, where some were
  only logged, and remove their temporary database.
