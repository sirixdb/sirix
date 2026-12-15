---
section: Changed
---
- **`NodeReadOnlyTrx.getLastModifiedRevisionNumber()` is abstract.** The stable read
  transaction interface declares the per-node last-modified accessor the same way as
  `getPreviousRevisionNumber()`, so a missing implementation is a compile error instead
  of an `UnsupportedOperationException` raised from inside a serializer. Every reader
  Sirix ships implements it; an out-of-tree implementor that inherits neither
  `AbstractNodeReadOnlyTrx` nor `ForwardingJsonNodeReadOnlyTrx` /
  `ForwardingXmlNodeReadOnlyTrx` has to add it to compile against this release.
