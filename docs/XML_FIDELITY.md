# What SirixDB keeps of an XML document

An XML document has text that a person wrote and markup that a parser reads. This page says, item by
item, what a load keeps and what a written-out document holds.

## What was lost

Measured on `266721b057` with one small document per item, loaded and written out through each way
that can be reached from a Java program. *Kept* means the item comes back with every character.

### Ways in

- **Library loader:** `XmlShredder`. It serves `insertSubtreeAsFirstChild`, `…LeftSibling`,
  `…RightSibling` and `replaceNode(XMLEventReader)`, `FMSEImport` and `xn:import`, the REST create,
  update and upload routes, the MCP create tool and the command-line client.
- **Query loader:** Brackit's `DocumentParser`. It serves `xn:load`, `xn:replace-resource-from` and
  the document of the shell's `-f`.

| Item | Library loader | Query loader |
|---|---|---|
| White space at the ends of a text, `see <b>x</b> of` | **lost** | **lost** |
| Text of white space only between words, `<b>a</b> <i>b</i>` | **lost** | **lost** |
| Text of white space only in an element, `<b>  </b>` | **lost** | **lost** |
| Indentation between elements | **lost** | **lost** |
| White space inside a text | kept | kept |
| Comment or processing instruction before the root | kept; `xn:import` fails with an `AssertionError` | kept in a new database; refused in an existing one |
| Comment or processing instruction after the root | **lost** | kept in a new database; refused in an existing one |
| Comment inside the root | kept | **white space at its ends lost**; two comments side by side become one |
| Empty comment | **lost** | **lost** |
| Processing instruction inside the root | kept | kept |
| Characters in a CDATA section | as any text: **ends lost** | as any text: **ends lost** |
| Boundary of a CDATA section | not kept: not in the data model | not kept |
| Character references, `&#32;` `&#13;` `&#x1F600;` | kept as characters, **ends lost** | the same |
| `&amp;` `&lt;` `&gt;` `&quot;` `&apos;` | kept as characters | kept as characters |
| Entity declared in the document | refused | replaced by its text |
| Line break or tab written in an attribute value | changed to a space: XML 1.0, 3.3.3 | the same |
| Line break or tab as a character reference in an attribute value | kept | kept |
| White space at the ends of an attribute value | kept | kept |
| Namespace declarations, used or not, `xmlns=""` | kept | kept, in another order |
| Line endings CR LF and CR | changed to LF: XML 1.0, 2.11 | the same |
| `<p></p>` and `<p/>` | the same element | the same element |
| XML declaration (version, encoding, standalone) | not kept | not kept |
| Document type declaration | not kept | not kept |
| Attribute default from the internal subset | **lost** | kept as an attribute |

The `main` program of `XmlShredder` also left out every comment and processing instruction unless its
third argument was `true`.

`XMLUpdateShredder`, which changes a stored document into a given one, trimmed the same texts.

### Copies

| Way | What was lost |
|---|---|
| `copySubtreeAs…` and `replaceNode(XmlNodeReadOnlyTrx)` of an element | nothing |
| The same from a document node | everything but the first child: with a comment before the root, the root itself |
| `xn:store` of a stored document | a document with a comment or processing instruction outside its root was refused |

`xn:store` of an element written in a query keeps what the query compiler built. By XQuery's default
the compiler strips white space that stands alone between constructors; `declare boundary-space
preserve` keeps it. That is the query's text, not a loaded document.

### Ways out

| Way | What was lost or changed |
|---|---|
| `XmlSerializer`, plain | nothing that is stored |
| `XmlSerializer` with `prettyPrint()`, all REST answers, `sirix-cli … --pretty-print` | white space added inside sentences: `see <b>x</b> of` gets line breaks around `<b>` |
| `XmlDBSerializer` | nothing that is stored |
| Query result as text: shell, `xn:serialize`, MCP, `Query.serialize` | everything outside the root of a document; one space added at both ends of a comment |
| `SAXSerializer` | a comment is reported as text |
| `StAXSerializer` | nothing that is stored |
