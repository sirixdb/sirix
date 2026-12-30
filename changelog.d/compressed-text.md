---
section: Fixed
---
- **Text compression keeps long values.** With `useTextCompression(true)` an XML text, comment or processing instruction
  of about 1,550 bytes or more could not be read after its commit. Stores written with this setting before the repair
  hold the plain bytes under the wrong mark and have to be loaded again (TXN-921).
