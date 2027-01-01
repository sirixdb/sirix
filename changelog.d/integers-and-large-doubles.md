---
section: Fixed
---
- **Integers and doubles from 2^53 on.** A scan compared them exactly, every other evaluation as doubles:
  `9007199254740993 le 9007199254740992e0` was false in one and true in the other.
