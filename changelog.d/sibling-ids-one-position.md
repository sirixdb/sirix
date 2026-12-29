---
section: Fixed
---
- **A value inserted between two others gets a position of its own.** With DeweyIDs on, a wrong rounding
  in `SirixDeweyID.newBetween` could give two neighbours the same position.
