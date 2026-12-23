---
section: Changed
---
- **`NodeReadOnlyTrx.getLastModifiedRevisionNumber()` is abstract.** The stable read
  transaction interface declares the per-node last-modified accessor alongside
  `getPreviousRevisionNumber()`. Every reader Sirix ships implements it; an out-of-tree implementor that inherits neither
  `AbstractNodeReadOnlyTrx` nor `ForwardingJsonNodeReadOnlyTrx` /
  `ForwardingXmlNodeReadOnlyTrx` has to add it to compile against this release.
