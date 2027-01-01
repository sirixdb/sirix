---
section: Fixed
---
- **Zeros, number types and group keys on the fast routes.** Scans and projection indexes take -0.0 and 0.0 as equal,
  `min` and `max` keep the type of the value, and groups keep the type of their key. Groupings by floats, -0.0 or mixed
  numbers no longer end in an error.
