---
section: Fixed
---
- **`ne` over whole numbers and decimals** — A comparison `ne` with a whole number failed with `bad cmpOp 6` when a page
  had decimals and whole numbers in the field. It is answered now. `ne` with a fraction, as in `$u.v ne 2.5`, was false for every
  whole number and is true for all of them now.
