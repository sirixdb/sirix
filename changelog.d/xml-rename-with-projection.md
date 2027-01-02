---
section: Fixed
---
- With a projection index, the element around the records of an XML resource can be renamed; the change failed and the
  transaction had to be rolled back. An element that becomes a field by its new name is followed by the index from then on; a
  later change of its text in the same transaction was missed.
