---
section: Fixed
---
- **A document type definition has one meaning for every way to load XML, and nothing it names is
  opened.** `xn:load`, the shell, `bit:load` and the store functions read external entities, so a
  document could store the content of a server's file or make the server fetch an address. The library,
  `xn:import`, REST and the command line left declared attribute defaults out without a message. All of
  them now apply the internal subset as XML 1.0 demands (entities, attribute defaults, normalization by
  type) and bound its expansion. An external subset without `standalone="yes"`, a
  reference to an external or undeclared entity, and attributes of the types `ENTITY` and `NOTATION` are
  refused by name. The option `ignoreExternalDefinitions` (`--ignore-external-definitions` on a command
  line) loads XHTML, DocBook and XMark files without the definitions they name. XML queries over REST
  and the MCP server accept documents with an internal subset. A refused XML document in a REST request
  is answered with 400 and the reason instead of 500. The shell's `-f` loads an XML file again: it took
  the path of the file for the name of the database
