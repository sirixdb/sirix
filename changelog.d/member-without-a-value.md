---
section: Fixed
---
- **Members without a value.** An inserted object with a member such as `{"z":()}` is stored with `null` there, as it is
  printed. Before, the update failed with a `NullPointerException`.
