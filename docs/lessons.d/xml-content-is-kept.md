---
kind: row
---
| Every XML load cut the ends of texts and stopped behind the root element. The tests had been written around it: their documents had no spaces there, the random generator trimmed its own texts, and round trips compared two loads with each other. | Compare what is stored with what was given, item by item, using a parser that is not the one under test, and let the generator draw what the rule under test would change. | [A load changed the text of an XML document](postmortems/2026-12-30-xml-load-changed-the-text.md), `XmlLoadContentTest`, `XmlContentPropertyTest` |
