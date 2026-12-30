---
section: Fixed
---
- Reusing a record page discards its previous fragment checksums, and refusing an unreserved
  projection value key leaves the value page unchanged.
- Refusing an unrepresentable JSON field name or replacement string, or a duplicate XML namespace
  prefix, leaves pending edits and the automatic-commit mutation count unchanged.
