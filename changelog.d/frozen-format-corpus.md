---
section: Added
---
- **Frozen format corpus, ready for the freeze.** A generator with a fixed seed and clock writes 62
  small stores that together hold every page kind, encoding, versioning type, index kind, record kind
  and resource setting of the 1.0 format; `spec/FMT-corpus-inventory.md` says which store holds what,
  and a test fails when the code gains a form that is not listed. When the format is final,
  `./gradlew :sirix-core:freezeFormatCorpus -Prelease=1.0` writes the stores once, and a CI job then
  refuses every change of them. (FMT-208, FMT-405 to FMT-408)
