---
kind: row
---
| `XmlNodeTrxImpl.copy` opened its own reader, then refused an attribute or namespace source before the `try` that closes it, so every refused copy left a read transaction open. | Open the `try` that closes a resource directly after acquiring it, before any validation that can throw. A refusal test also asserts what the call left open, not only the exception and the unchanged data. | [Refused XML copy reader](postmortems/2026-12-24-xml-copy-refused-source-reader.md), `XmlSubtreeCopyTest` |
