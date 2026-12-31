# What SirixDB keeps of an XML document

An XML document has text that a person wrote and markup that a parser reads. This page says, item by
item, what a load keeps and what a written-out document holds.

The rule is [JAPI-318](../spec/JAPI-java-api.md#japi-318--a-load-keeps-the-content-of-an-xml-document)
for the way in and [JAPI-319](../spec/JAPI-java-api.md#japi-319--writing-out-an-xml-document-keeps-its-content)
for the way out: what is stored is the content of the document by the XML Information Set, and every
text keeps every character.

## The default

Text of white space only, such as the indentation between elements, is content too. A load keeps it
unless the caller asks for `dropWhitespaceOnlyText`. That option leaves out whole texts of white
space only and never touches the ends of another text.

**The maintainer decided this default on 31 December 2026.** The option stays, so both behaviours are
built.

What other systems do when nothing is said. The pages were read through a search engine on
2026-12-30, not opened one by one; versions may differ.

| System | Default | To get the other behaviour |
|---|---|---|
| BaseX 10 and later | keeps all white space | [`STRIPWS`](https://docs.basex.org/main/Options); up to BaseX 9 the default (`CHOP`) cut the ends of texts and dropped empty ones |
| eXist-db | drops white space between elements, keeps the ends of texts | [`preserve-whitespace-mixed-content`, `suppress-whitespace`](https://exist-db.org/exist/apps/doc/configuration) |
| Oracle Database | drops it | none: ["the behavior is always STRIP WHITESPACE"](https://docs.oracle.com/en/database/oracle/oracle-database/21/sqlrf/Oracle-Compliance-with-SQLXML2011.html) |
| IBM Db2 | drops it | [`XMLPARSE … PRESERVE WHITESPACE`](https://www.ibm.com/docs/en/SSEPEK_13.0.0/xml/src/tpc/db2z_parsewhitespace.html) |
| SQL Server | drops it | [`CONVERT(xml, …, 1)`](https://learn.microsoft.com/en-us/sql/relational-databases/xml/create-instances-of-xml-data) |
| Saxon | keeps it, except where a DTD or schema declares element content | [strip all or none](https://www.saxonica.com/html/documentation9.6/sourcedocs/whitespace.html) |
| MarkLogic | not found | |

BaseX is the closest relative of SirixDB. It changed from cutting to keeping in version 10.

For keeping: only this default returns the document that was given, and it is the safe one, because
a dropped text cannot be brought back while a kept one can be ignored. `<b>a</b> <i>b</i>` shows
why a load cannot guess: that single space separates two words. Against it: an indented document
stores one more record per line.

What keeping it costs, counted on a document of 30,000 sections `<p n="…"><h>…</h><t>…</t></p>`,
once without white space between the elements and once with one line and an indentation per element
(2,036,681 and 2,516,682 characters):

| Load | Records | Bytes used in `sirix.data` | Allocated by the load | Per record | By the commit |
|---|---|---|---|---|---|
| before, plain | 180,001 | 693,563 | 220,060,784 | 1,222.6 | 395,200 |
| now, plain | 180,001 | 693,563 | 216,295,128 | 1,201.6 | 394,048 |
| before, indented | 180,001 | 693,563 | 240,220,920 | 1,334.6 | 394,712 |
| **now, indented, kept (the default)** | 300,002 | 785,851 | 296,242,840 | 987.5 | 499,176 |
| now, indented, `dropWhitespaceOnlyText` | 180,001 | 693,563 | 230,695,280 | 1,281.6 | 395,080 |

So for an indented document of small elements the default means 67 % more records and 13 % more
stored bytes. Pages are compressed, and equal indentation compresses well. A document without
indentation stores the same bytes and allocates a little less than before.

**Price of the other default.** With `dropWhitespaceOnlyText` as the default those records and bytes
are saved, but a load silently joins words as in `<b>a</b> <i>b</i>`, and nobody can see afterwards
that a space was there.

### The form of a REST answer

An XML answer over REST used to be indented always. It is now exact, and `prettyPrint` asks for the
indented form, as it does for JSON
([REST-226](../spec/REST-api.md#rest-226--the-content-of-an-xml-document-over-rest)).
**The maintainer decided this too on 31 December 2026.** It changes the look of an answer
for a client that did not ask for anything. The price of the other one: a client that reads a
document and stores it again adds white space to it with every round, because a reader cannot tell
the server's indentation from the document's own.

A fragment event reader that has not reported `START_DOCUMENT` keeps whitespace before its first
element and in a text-only fragment when inserted inside an element. This applies to first-child
and sibling insertions and reader replacements. At a document-node target whitespace is omitted,
because a document node cannot own text. `dropWhitespaceOnlyText` still explicitly removes such
fragment text.

## What is kept now

Every way in and out follows the same rule. *Kept* means every character of the item. There is one
reader for all ways in, so the table has one column.

| Item | A load |
|---|---|
| Text, white space at its ends included | kept |
| Text of white space only, inside the root | kept, also where a DTD declares element content; left out with `dropWhitespaceOnlyText` |
| White space outside the root of a whole document | not content: XML 1.0, `Misc` |
| Comment or processing instruction before, inside or after the root | kept, an empty comment too |
| Characters in a CDATA section, character references, `&amp;` and its kind | kept as characters |
| Boundary of a CDATA section | not kept: not in the data model |
| Entity declared in the document | replaced by its text |
| Attribute default from the internal subset | kept as an attribute |
| Line break or tab written in an attribute value | changed to a space: XML 1.0, 3.3.3 |
| Line break or tab as a character reference in an attribute value | kept |
| Namespace declarations, used or not, `xmlns=""` | kept, in their order; the nodes of `bit:parse` hold them by prefix |
| Line endings CR LF and CR | changed to LF: XML 1.0, 2.11 |
| `<p></p>` and `<p/>` | the same element |
| Encoding of a file or a REST body | as the document declares |
| Encoding declared in a document given as a string | no effect: a string is decoded already |
| Half of a surrogate pair, which is no character | refused |
| XML declaration, document type declaration | not kept |

`XmlDocumentReaders` opens every document. `XmlShredder` takes its events for reader-based subtree
insertions and replacements, `FMSEImport` and `xn:import`, REST create, update and upload routes, the
MCP create tool and the command-line client. `XmlDocumentParser` takes them for `xn:load`,
`xn:replace-resource-from` and the shell's `-f`. A Brackit `DocumentParser` that a program or
`bit:load` hands to a store, and the one of `bit:parse`, gives its source to `XmlDocumentParser`.
A program that builds an event reader of its own decides itself how it is configured.

`XmlSerializer`, `XmlDBSerializer`,
`SAXSerializer`, `StAXSerializer`, query results as text and REST answers write everything that is
stored, comments and processing instructions outside the root included, and write a character that
a parser would change as a reference. Pretty printing adds white space only where an element has no
text of its own and is not inside one that has.

## Documents with a document type definition

[JAPI-320](../spec/JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition) says
what a load owes such a document. XML 1.0 leaves no choice about the internal subset: a processor
that does not validate must still read it, replace the entities it declares, supply the attribute
defaults and normalize attribute values by their declared types (5.1). A processor need not read
anything outside the document, and SirixDB never does.

Until 31 December 2026 the same text gave two documents, and one of the two ways opened what a document
named. The table shows small documents, read before and after; *library* stands for `XmlShredder`,
`xn:import` of a file, REST bodies and the command line.

| Document | library, before | `xn:load`, stores, before | every way, now |
|---|---|---|---|
| attribute default | **left out without a message** | supplied | supplied |
| value of a declared `NMTOKEN`, `a=' x '` | **not normalized** | `x` | `x` |
| reference to a declared entity | refused | replaced | replaced |
| external entity, a file of the server | refused | **its content was stored** | refused by name |
| external entity, an HTTP address | refused | **fetched and stored** | refused by name, no connection |
| external subset or parameter entity, a file or an address | **ignored without a message** | **opened** | refused by name, no connection |
| entity that contains itself | refused | refused | refused by name |
| 200 defaults on each of 1,000 elements | left out | **stored without a bound** | refused |
| undeclared parameter entity | ignored without a message | ignored without a message | refused by name |

`bit:parse` left a reference to an entity in the text as `&e;` and cut the ends of texts. A query over
REST and the MCP server refused every document type declaration; they now take one, since the reader
is safe by itself. Over REST a refused document answers 400 with the reason; it was a 500 without one.

A document without a definition costs no more than before. One more element with two attributes and a
text allocates 1,760 bytes for its events before and after, to the byte; through the store functions
288 instead of 336, because the reader reports a text once where the old one copied it. An empty
document allocates 23 KB instead of 29 KB, through the store functions 19 KB instead of 31 KB.
`XmlReaderAllocationBudgetTest` and `XmlDocumentParserAllocationBudgetTest` hold these figures. A
document with a definition is read twice as far as the definition goes: a second parser of the JDK
reports the declarations, because the first one supplies defaults unreliably. The characters before the
root element are kept for that, and nothing else of a document.

Bytes allocated for the events of a document without a definition, by the kind of its source, against
the parser of the JDK that ignores definitions, as `XmlShredder` configured it before:

| Source | empty document, before | now | one more element, before | now |
|---|---|---|---|---|
| string | 25,232 | 23,048 | 1,760 | 1,760 |
| bytes | 25,480 | 23,296 | 1,785 | 1,785 |
| `BufferedReader` of a program | 41,680 | 40,616 | 1,760 | 1,760 |
| `BufferedInputStream` of a program | 33,728 | 32,144 | 1,785 | 1,785 |

### White space in declared element content

It is kept, and `dropWhitespaceOnlyText` leaves it out as it does all white space between elements.
**The maintainer decided this on 31 December 2026**: one rule holds for every document, and XML 1.0
(2.10) asks a processor to pass every character on. The first version of this reader left such white
space out, as the query loader did before it, because the XQuery data model takes it for no content. The
price of keeping it is that of every indentation (see [The default](#the-default)).

### Documents that name an external subset

XHTML, DocBook and XMark files do. By default a load refuses them by name, because the attributes and
entities the subset declares would be missing and nobody could see it. A document that says
`standalone="yes"` is loaded, since it says that nothing is missing. For the others there is one option,
**decided by the maintainer on 31 December 2026**: `ignoreExternalDefinitions` loads a document without
the external definitions.

```java
XmlShredder.createFileReader(input, XmlLoadOptions.DEFAULT.withIgnoreExternalDefinitions(true));
```

| Way in | How |
|---|---|
| library | `XmlLoadOptions`, for `XmlShredder.create…Reader` and `FMSEImport.importNewVersion` |
| `xn:load`, `xn:replace-resource-from`, `xn:import` | `{"ignoreExternalDefinitions": true()}` |
| stores | `new XmlDocumentParser(document, options)`, or `XmlStoreOptions.ofLoad(options)` with any parser |
| REST | `?ignoreExternalDefinitions=true` |
| MCP, `sirix_create_resource` | `"ignoreExternalDefinitions": true` |
| command line, shell with `-f` | `--ignore-external-definitions` |

Nothing outside is read. The internal subset counts. A reference to an entity that the document does not
declare is an error with its name: `&nbsp;` in an XHTML file is one, because only the subset declares it.
The parser of the JDK would drop such a reference in silence, so it is given the text without the
external identifier. An external general entity, `<!ENTITY chapter SYSTEM "chapter.xml">`, is content and
stays refused.

### Choices, and the price of the other ones

These choices were made with the implementation; a maintainer could decide each of them differently.

- **After an external parameter entity that is not read, later declarations still count** with
  `ignoreExternalDefinitions`. XML 1.0 (5.1) tells a processor to stop there, since the entity could
  have declared the same names first. Stopping would leave declared defaults out without a word, which
  the caller did not ask for. The price: where the unread entity did declare a name first, another value
  is stored than a processor that reads it would report.
- **A namespace declaration that only the definition supplies is refused.** Applying it would be
  exact for the names below it, but the reader of the JDK resolves names before the default is
  known, so the load would need a namespace resolution of its own.
- **`ENTITY` and `NOTATION` attributes are refused.** Storing their names as text would load more
  documents, whose values mean nothing without declarations that are not stored.
- **The bounds are fixed numbers.** 64,000 replacements and 1,000,000 characters are above the present
  defaults of the JDK (2,500 and 100,000), because a text with a character entity in each line needs
  thousands of replacements, and small enough that no document costs more than some megabytes. Bounds
  an operator can move would need a setting, and the same text could load on one server and not on
  another.
- **The parser is the one of the JDK**, whatever StAX library stands on the class path. A faster one
  would have to prove these rules again.

### Still open

- The type of an attribute is not stored, so nothing knows after a load that an attribute was declared
  as `ID`. `xml:id` is stored like any attribute and not checked for uniqueness.
- The JDK refuses documents nested deeper than 100 elements and elements with more than 200
  attributes, with or without a definition. That was so before.
- REST does not read a `charset` in the `Content-Type` header of an XML body. The document's own
  declaration decides.
- An XML node inside a JSON value of a query result is written by Brackit, not by SirixDB.
- `XMLUpdateShredder` is deprecated and used by tests alone. Where an old and a new text meet it
  joins them. Its removal is recommended.

## What the paths cost

Bytes allocated, counted per thread in a JVM without a top compilation tier, before and after. Page
reads and bytes stored are those of the same documents.

| Operation | Before | Now |
|---|---|---|
| Library load, an element without a text | 652 | 652 |
| Library load, its text of six characters | 258 | 210 |
| Library load, a text with a space at both ends | 306, stored cut | 210 |
| `XmlSerializer`, the plain document of 180,001 records, in all | 3,518,264 | 3,518,272 |
| The same with `prettyPrint()` | 11,850,992 | 11,883,016 |
| `xn:load` into a new database, per record | 2,930.8 | 2,930.6 |
| `xn:load` into an existing database, per record | 3,625.8 | 3,625.7 |
| `xn:store` of a stored document, per record | 3,706.7 | 3,706.7 |
| Query result as text, per record | 694.4 | 694.4 |
| Query result as text, pretty printed, per record | 694.4 | 940.4 |

Pretty printing a query result costs more, because it now first looks for the elements that have a
text; without that look it cannot leave their sentences alone. It is asked for, never the default.
`XmlLoadAllocationBudgetTest` holds the figures of the load.

## What was lost

Measured on `266721b057` with one small document per item, loaded and written out through each way
that can be reached from a Java program. *Kept* means the item comes back with every character.

### Ways in

At the measured revision the library paths used `XmlShredder`, and the query paths used Brackit's
`DocumentParser`. The current loader mapping is under [What is kept now](#what-is-kept-now).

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
| Letters outside ASCII in a string that declares another encoding than UTF-8, `§ 5 für` | **changed**: stored as `Â§ 5 fÃ¼r` | kept |
| The same in the body of a REST update | **changed or lost**: the body was decoded as UTF-8 | not used |
| Half of a surrogate pair in a string | **changed** to `?` | refused |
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
| Query result as text: shell, `xn:serialize`, MCP | everything outside the root of a document; one space added at both ends of a comment |
| `SAXSerializer` | a comment is reported as text |
| `StAXSerializer` | nothing that is stored |
