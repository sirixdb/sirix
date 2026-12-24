---
kind: row
---
| XML subtree copy was built from the serializer and the import parser, so it silently took over the import's trimming, its dropping of empty nodes and an unordered attribute map. Every copy test used a source that had been imported, on which trimming changes nothing. | Compare a copy with its source over everything the model stores, not over a few chosen values, and build the source with the API that can store the values an import cannot. Do not reuse a normalizing path for an operation that must preserve. | [XML copy write-up](postmortems/2026-12-xml-subtree-copy-through-import-parser.md), `XmlSubtreeCopyTest`, `XmlSubtreeCopyPropertyTest` |
