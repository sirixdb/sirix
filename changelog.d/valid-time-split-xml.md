---
section: Added
---
- **Embedded Java programs can change or delete XML records for a part of their valid time.** `ValidTimeSplit.update` and `ValidTimeSplit.delete` take an XML writer too, with the guarantees they have for JSON. A record is an element below the document element, its bounds are the two attributes or the two child elements that the resource is configured with, and every piece keeps the element's text, comments, processing instructions and namespaces as they were. `ValidTimeSplitPatch.forXml` compiles a patch whose paths name child elements and attributes, such as `address/city` or `@status`; a name in a namespace is written `Q{uri}name`. See [the specification](spec/VTP-valid-time-split.md).
