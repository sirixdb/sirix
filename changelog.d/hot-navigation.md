---
section: Removed
---
- Removed the unused public `PartialKeyMapping` class and `DiscriminativeBitComputer.extractPartialKey` method. Some JDKs miscompiled fixed-key calls. HOT node lookups use `HOTIndirectPage.computeDensePartialKey`.
