---
section: Fixed
---
- Reusing a record page discards its previous fragment checksums, and refusing an unreserved
  projection value key leaves the value page unchanged.
- Refusing an unrepresentable JSON field name or replacement string, or a duplicate XML namespace
  prefix, leaves pending edits and the automatic-commit mutation count unchanged.
- Reject invalid JSON primitive carriers, incompatible single-node operations, and XML attribute,
  namespace and binding conflicts before mutation accounting or modification of existing records.
  XML query node wrappers preserve an existing writer when a conflicting name is refused.
- Validate XML stream insertion and replacement anchors before accounting, and make a failed
  streaming replacement rollback-only.
