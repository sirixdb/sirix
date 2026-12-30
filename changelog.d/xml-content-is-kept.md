---
section: Fixed
---
- **An XML document is stored and written out with all of its text.** A load used to cut the white
  space off both ends of every text, to leave out texts of white space only and to stop at the end
  tag of the root element, so `<p>see <b>section 5</b> of</p>` became `<p>see<b>section 5</b>of</p>`.
  Every way in and out now keeps every character, and the comments and processing instructions
  outside the root element: the library, `xn:load`, `xn:import`, `xn:replace-resource-from`, REST, the
  MCP server, the shell and the command line. Indentation is content too and is kept;
  `dropWhitespaceOnlyText` (`--drop-whitespace-only-text` on the command line) leaves out texts of
  white space only and never the ends of other texts. An indented document therefore stores more
  records than before. XML answers over REST are no longer indented unless the request has
  `prettyPrint`, and pretty printing no longer adds white space inside sentences. A document that is
  not well-formed behind its root element is refused. A document given as a string is read by its
  characters, whatever encoding it declares, and the body of a REST update by the encoding it
  declares; both used to change letters outside ASCII. Documents stored before keep the text they
  have; load them again to get theirs back
  ([what is kept](docs/XML_FIDELITY.md),
  [write-up](docs/postmortems/2026-12-30-xml-load-changed-the-text.md)).
