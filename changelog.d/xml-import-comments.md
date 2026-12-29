---
section: Fixed
---
- **Stored XML can be printed and parsed again.** An import keeps empty comments, which it left out. `setName` refuses a
  name that XML does not allow, as the inserts do. The empty name of an element or attribute, `?>` in a processing
  instruction and a namespace URI with a char that XML does not allow are refused. A refused namespace declaration
  leaves the cursor where it was (TXN-921).
  XML given as a string is read as the chars it holds, whatever encoding its declaration names; half a surrogate pair
  in it is refused, where it was stored as `?`.
