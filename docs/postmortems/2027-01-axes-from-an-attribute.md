# Bug: `following::` and `preceding::` from an attribute selected nothing

- **Fix/issue:** no public issue. Requirement:
  [QRY-810](../../spec/QRY-query-execution.md#qry-810--following-and-preceding-from-an-attribute).
- **Symptom:** `$doc//@id/following::node()` and `$doc//@id/preceding::node()` were empty for every attribute.
- **Trigger:** One of the two axes from an attribute, in a query or with the XPath engine of the library, and from a
  namespace in the programming interface.
- **Root cause:** `FollowingAxis` and `PrecedingAxis` began with a check that ended the axis for an attribute or a
  namespace. XPath says that these nodes are not *on* the axes; the check took that for a rule about the context node.
- **Why tests missed it:** Two tests asked for the axes of an attribute and expected nothing, as the code answered.
- **Fix:** Both axes start from the element of the attribute. `following` begins with the children of that element, since
  an attribute stands before them in document order; `preceding` leaves the element out, since it is an ancestor.
- **Not repaired here:** with the `CompileChain` of the query library, `following::` from an attribute leaves out the
  content of the element and `preceding::` is wrong. The library walks the nodes itself there.
- **Regression test:** `StepsFromAnAttributeTest`, `XPathAxisTest` and `XmlDocumentOrderAxesPropertyTest`, which
  compares both axes from every node of random documents with the definition.
- **Lesson:** Derive the expected nodes of an axis from its definition, for every kind of context node.
