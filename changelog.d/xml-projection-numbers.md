---
section: Fixed
---
- **Numbers in a projection index on an XML resource are what the document gives.** Texts such as `1d` or
  `0x1p3` are no longer numbers, `-0` and integers beyond 2^53 are read from the document, and a number whose
  text is not its plain form, such as `1.50`, is marked (TXN-916, FMT-312).
