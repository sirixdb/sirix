# Design: XML databases in the history export and import

**Status: designed, not built.** The history export and import of a JSON database is described in
`docs/EXPORT_IMPORT.md` and specified in FMT-701 to FMT-705 on the branch
`claude/sirixdb-1-0-release-f23mw8` (read at commit `414df4a3`). It refuses XML databases. This
document defines the lines for XML in the same form, checks them against the rules there, and says
what building them takes.

**Result.** The form carries XML: the stream, its checks, the commit data, the settings and the index
definitions need no change, and seven kinds of node need lines of their own. The import does not carry
it. What installs a revision into a store is written for JSON records, and nothing for XML exists beside
it; TXN-406 says so for the history copy. An XML import on the present code would be a second
installer. It is therefore not built here. [Size and steps](#size-and-steps) gives the way that ends
with one.

The facts about stored XML below were read from a store that this branch wrote, not only from the
source: a document with every kind of node, eight later commits, DeweyIDs, hashes and a path summary.

## The lines

Every rule of FMT-701 stays as it is: one JSON object per line, the first member names the kind, the
same order of lines in a revision, whole nodes and never parts of them, a check after every
revision. The first line of an XML export is

```json
{"sirixExport":2,"databaseType":"XML"}
```

A JSON export keeps `"sirixExport":1`, and so all its bytes. FMT-701 asks for a new number when a reader
of version 1 cannot read the lines.

### Nodes

The members come in the order of this table. A member with the value *absent* is left out.

| Member | Value | Absent means |
|---|---|---|
| `kind` | `document`, `element`, `attribute`, `namespace`, `text`, `comment`, `instruction` | never absent |
| `prefix`, `prefixKey` | prefix as written, and its key | no prefix |
| `name`, `nameKey` | local name of an element or attribute, target of an instruction, and its key | not one of these kinds |
| `uri`, `uriKey` | namespace URI and its key | an element: no namespace; another named kind: the empty URI at key 0 |
| `parent` | node key | the document |
| `left`, `right`, `first`, `last` | node keys; never for an attribute or a namespace | there is none |
| `namespaces`, `attributes` | arrays of node keys, in the stored order; only for an element | the element has none |
| `children`, `descendants` | stored counts; attributes and namespaces are in neither | 0, or not stored |
| `path` | class in the path summary; 0 as for JSON | none (`text`, `comment`) |
| `previous`, `modified`, `hash`, `dewey` | as for JSON | as for JSON |
| `value` | string of an `attribute`, `text`, `comment` or `instruction` | not one of these kinds |

`<p:a xmlns:p="u" y="2">t</p:a>` in revision 1, without hashes and DeweyIDs:

```json
{"node":0,"kind":"document","first":1,"last":1,"children":1,"descendants":2,"path":0}
{"node":1,"kind":"element","prefix":"p","prefixKey":112,"name":"a","nameKey":97,"uri":"u","uriKey":117,"parent":0,"first":4,"last":4,"namespaces":[2],"attributes":[3],"children":1,"descendants":1,"path":1,"modified":1}
{"node":2,"kind":"namespace","prefix":"p","prefixKey":112,"uri":"u","uriKey":117,"parent":1,"path":2,"modified":1}
{"node":3,"kind":"attribute","name":"y","nameKey":121,"parent":1,"path":3,"modified":1,"value":"2"}
{"node":4,"kind":"text","parent":1,"modified":1,"value":"t"}
```

- **Every kind has a line of its own**, because every kind has a node key, stamps, a hash and a DeweyID
  that a caller can read. An attribute inside the line of its element would need all of them there.
- **Prefixes are content.** `p:a` and `q:a` in one namespace are two documents
  ([XML_FIDELITY.md](XML_FIDELITY.md)), so the prefix is written, not only the namespace. A declaration
  is a node; the bindings in scope of an element follow from the declarations above it and are not
  written.
- **The empty URI has a key, and not always 0.** An attribute, instruction or class without a namespace
  names the entry of the empty URI, an element without one names none. The entry has key 0 unless a
  URI with the Java hash 0 came first; then it is the next free key, and the line says so.
- **Text** follows FMT-701. XML 1.0 has no character that a line could not hold.

### Order

The order of the children is in `left`, `right`, `first` and `last`, as for JSON. Attributes and
namespaces have no siblings; the element holds two lists, and the lines carry both in full. In a store
of today both lists ascend by key, because an insertion appends and a removal keeps the rest. The
form does not rely on it: a reader takes the order from the list. The order of attributes in the source
text is not known to the store and is no part of the export.

### Names

An XML resource has four dictionaries where a JSON resource has one: elements, attributes, namespaces
and instructions. A prefix and a local name are in the dictionary of their node's kind. Every URI, of
any kind of node, is in that of the namespaces, together with the prefixes of declarations. The lines
for names that stay taken (FMT-503) therefore name the dictionary, and come by dictionary in this
order and then by key:

```json
{"keptName":2112,"dictionary":"element","name":"Aa"}
{"releasedName":2112,"dictionary":"attribute"}
```

Each writer enters the reserved name `xs:untyped` in all four dictionaries. It is in every XML resource
from revision 0, so the copy has it without a line.

### Path classes

| Member | JSON | XML |
|---|---|---|
| `kind` | `document`, `field`, `array` | `document`, `element`, `attribute`, `namespace`, `instruction` |
| names | `name`, `nameKey` | the six members of a node; an absent `uri` is key 0 for every class |
| `last` | written | never: an XML resource does not store the last child of a class |

The children of a class are linked with the newest first. The links are carried as they are.

### DeweyIDs

They are carried for every node. An attribute is below division 1 of its element and a declaration
below division 0 (`1.17.1.33`, `1.17.0.17`), ascending in the order of the lists. The import checks
them there, and those of the children as for JSON.

### Valid time, commit data, settings and indexes

- **Valid time** has nothing of its own in the stream. The two paths are settings
  (`validTimeConfig`, CONF-112: both attributes or both child elements of a record), and the bounds are
  ordinary nodes. An XML resource has no valid-time index and no temporal aggregate to rebuild.
  A resource from before CONF-112 can hold paths that creation refuses today. Its export must be
  refused by name, because the import could not create it.
- **Commit data** are the members of the `revision` line, unchanged: time, author, message, revert,
  highest node key and highest path key.
- **Settings** are unchanged. Whether a text is stored compressed follows from them and is not written.
- **Indexes** of the kinds path, CAS, name and projection are carried by definition and built again, as
  for JSON.

## Against the round trip rules

| Rule | With these lines |
|---|---|
| FMT-701: applying revisions 1 to *r* gives revision *r* | holds: a line has every stored member of its node |
| FMT-701: ascending keys, no key twice, nothing sorted | holds for nodes, paths and histories: they come from the same walk over pages. Kept names: per dictionary |
| FMT-701: no line depends on a later one | holds as for JSON: an element names keys of later lines, as `first` does today |
| FMT-701: no page, fragment or codec | holds; `last` of a class is left out for that reason |
| FMT-702: a bounded number of nodes in memory | holds: one node at a time. An element with many attributes is one record in the store, too |
| FMT-702: only pages that differ are read | holds: the walk knows no kind of node |
| FMT-703: same answers in every revision, same bytes when exported again | needs name keys, lists, stamps, hashes and DeweyIDs. All are in the lines |
| FMT-703: the copy allocates the same keys afterwards | node and path keys by the two highest ones, name keys by the kept names |
| FMT-703: the import checks links, kinds, counts, DeweyIDs and names | the rules for JSON, and the five below |
| FMT-503: same entries, keys and counts in every revision | **fails for `xs:untyped`**: see below |
| FMT-704: carried, rebuilt, left out | the same three lists |

An import of XML has to refuse, besides what FMT-703 names:

1. a key in `attributes` or `namespaces` that names no node of that kind below this element, or names one
   twice, and an attribute or namespace that no list names;
2. two attributes of one element with the same expanded name, and two declarations of one prefix;
3. a prefix without a declaration of its namespace in scope;
4. a document node with a text below it or with more than one element. JSON requires exactly one child
   there; XML allows comments and instructions beside the element;
5. a name or a character that XML 1.0 does not allow. The writer checks both today, and an import does
   not go through its insertions.

**The count of `xs:untyped`.** Every revision counts this name up by one in all four dictionaries:
in revision 9 it stands at 10 (measured). No node carries it, but `getNameCount` reports it to a
caller. After a revert the count continues from the one of the target revision, so a copy cannot
derive it from the number of revisions. Two ways out: FMT-503 exempts the reserved name, or the
writer enters it once, when the resource is created. The second is recommended. It also saves four
counter records in every XML commit, and it has to be decided before the format is frozen.

## What the JSON code carries

Lines are counted without comments, blank lines and imports.

| Part | Lines | For XML |
|---|---|---|
| `ExportLines`, `ImportLines`, `ExportedSettings`, `ExportedIndexes`, `ExportRefusedException`, `TransferredResource` | 801 | unchanged |
| `JsonReplayPageWalk`, `JsonReplayManifest`, creation of the resource, commit with foreign time and author | 180, and the two methods | unchanged but for the name |
| `HistoryExport`, `HistoryImport`, `RevisionLines`, `JsonRevisionStream`, `JsonRevisionChanges`, `JsonDetachedSideState`, `JsonIdentityDelta` | 1,172 | the logic holds, the types are those of a JSON session and of JSON records |
| `NodeKinds`, `JsonReplayRecord`, `JsonReplayPathRecord`, `JsonReplayNodeFactory`, `JsonReplayGraphValidator`, `JsonReplayTransitionValidator`, `JsonImportedTree` | 746 | a counterpart: other kinds, names of three parts, nodes that no sibling chain reaches |
| the installer inside `JsonNodeTrxImpl` (`importRevision`, `loadRevision`, `installRevision` and their helpers) | 426 | does not exist for XML |
| the import in `JsonIndexController`, the epoch of the projection listener, the name import of `NamePage` | several hundred | typed on JSON; `NamePage` imports field names only |

The installer orders some twenty steps: old index entries out, records staged, links set, tree checked,
paths, histories and names installed, statistics moved, new index entries in, commit. A copy of it for
XML is the second mechanism that must not be. The same holds for the two validators.

An export alone would need only the first and third rows and about 300 lines more. It is not recommended:
FMT-703 is what proves an export complete, and nobody could prove this one.

## Size and steps

Estimated from the counts above. Each step ends with the tests of the JSON transfer unchanged and green.

| Step | Content | Main code | Tests |
|---|---|---|---|
| 1 | One installer: a record interface (key, kind, links, counts, path, stamps, hash, DeweyID), the delta, the walks and the index epochs over it, the installer out of `JsonNodeTrxImpl` into a class of its own with a small part per database type. JSON exports keep their bytes, JSON imports their work budgets | about 1,500 moved or changed, 200 new | none new; `HistoryTransferWorkBudgetTest` and the transfer tests hold it |
| 2 | `xs:untyped` once per resource, if so decided | about 20 | bytes per commit, counts per revision |
| 3 | XML part: records, node and path creation, four dictionaries, the five checks, path statistics of text and attribute values | about 900 new | about 900: damaged and contradicting streams per kind |
| 4 | Export and import opened for XML, CLI, reference | about 250 | about 1,600: random histories against a plain model in all four versioning types, a reader of the form without SirixDB, indexes, queries of every revision, bytes of the second export |

Together about 1,400 new lines, 1,500 moved ones and 2,500 lines of tests; the tests of the JSON transfer
are 4,661 lines. Step 1 is the risky one, because the history copy from an open source (TXN-406)
runs through the same installer. All steps need the release branch and this one merged; the code named
here is not on this branch.

Costs to watch: a read or an ordinary commit runs none of this code. Step 1 must not put an interface
call per record into the JSON import where a direct call is now; its budget test counts records and
pages, and allocation per node has to be counted before and after.

## Choices and their price

| Choice | Instead | Price of the other one |
|---|---|---|
| Design only | build an XML installer beside the JSON one | about 1,200 lines twice, and every later repair of the import twice |
| One installer first, then XML | XML first, unify later | JSON code stays untouched for now, and two installers are in 1.0 |
| Form version 2 for XML, 1 for JSON | one number for both | with 1 for both, a reader of version 1 refuses XML by the database type and not by the version. That is allowed only while no release has published version 1. With 2 for both, the bytes of every JSON export change |
| A line per attribute and declaration | nested in the element | fewer bytes, but a changed attribute writes the element again with all of them, and a node history by key no longer finds them |
| `uri` left out for the empty URI at key 0 | always written | about 20 bytes for almost every attribute |
| `last` of a class not written | write the marker −2 of the store | a detail of the record in the form |
| The export refuses valid-time paths that CONF-112 refuses | export them and let the import accept them | a second way to create a resource that skips the rule |

## Found on the way, not repaired

- A namespace whose URI has the Java hash 0 takes key 0 of the dictionary, which a path class without a
  namespace also names. `<p:a xmlns:p="f5a5a608" y="1"><b/></p:a>`, opened again, has the classes
  `{f5a5a608}b` and `{f5a5a608}y`; the nodes are right. A copy would repeat the fault, because it
  carries the keys.
- `xs:untyped` is counted up by every commit, as described above.
