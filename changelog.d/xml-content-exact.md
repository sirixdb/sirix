---
section: Fixed
---
- **XQuery Update keeps empty comments of inserted elements (#1686, QRY-908).** `insert node` and
  `replace node` dropped every empty comment inside an element, and left the texts before and after it
  as two text nodes side by side. A script of `xn:diff` with such an element now yields the second
  revision too.
- **Names inserted by XQuery Update keep their namespaces (QRY-908).** An attribute inserted with a
  prefix that is not declared at the element was stored without a declaration, so the serialized
  document was not well-formed. The prefix is now declared there; an attribute with a namespace and no
  prefix gets the prefix `ns_1`, `ns_2` and so on. An element without a namespace, constructed inside
  one that has a default namespace, now removes that default instead of taking it on when the document
  is read again. An attribute whose prefix stands for another namespace at the element is refused
  (`err:XUDY0023`); it was stored and read back in the wrong namespace.
- **A processing instruction that XML cannot hold is refused (JAPI-308).** `insertPIAs…` and `setValue`
  accepted data with `?>`, whose rest became text when the document was read again, and the target
  `xml`. Both now throw a `SirixUsageException`.
- **An XML string with a declared encoding is read correctly (JAPI-309).** `XmlShredder.createStringReader`,
  and with it REST inserts, the CLI, the MCP server and `xn:import`, turned `é` into `Ã©` when the XML
  declaration of the string named ISO-8859-1, and failed for UTF-16.
