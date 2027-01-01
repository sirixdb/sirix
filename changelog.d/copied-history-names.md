---
section: Fixed
---
- A copy of a history gives every field name the key it has in the source, also when a removed name
  shares its hash with another one. Until now a compiled scan over such a field found
  nothing in the copy (a count of 0 instead of 1), and the next commit gave the name a second key.
