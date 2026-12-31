---
section: Added
---
- **Format corpus preparation.** A generator with a fixed seed and clock writes 70
  small stores; `spec/FMT-corpus-inventory.md` owns their coverage and the remaining freeze blockers,
  and a test fails when the code gains a form that is not listed. When the blockers are resolved
  and the format is final,
  `./gradlew :sirix-core:freezeFormatCorpus -Prelease=1.0` writes the stores once, and a CI job then
  refuses every change of them. (FMT-208, FMT-405 to FMT-408)
