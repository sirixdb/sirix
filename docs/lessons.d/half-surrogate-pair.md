---
kind: row
---
| Text that UTF-8 cannot express was stored as `?`, because the JDK's encoders and readers replace it without a word. | Encode what is stored with `Utf8.encode` and decode input with `Utf8.reader`; neither replaces. A differential test needs the given value as a third side. | [Half a surrogate pair](postmortems/half-surrogate-pair.md), `HalfSurrogatePairTest` |
