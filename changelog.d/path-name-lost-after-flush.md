---
section: Fixed
---
- **A large transaction can insert a field again that it removed.** After pages were written before the commit, an insert, a rename or a move to the path of a removed field could fail with a `ClassCastException` (TXN-911).
