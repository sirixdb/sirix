---
section: Fixed
---
- **A JSON value that is moved to or from the document root stays right in the CAS index (JAPI-313).** An
  element moved to the root was not found by its value, and a root value moved into an array left its old
  entry behind. An index that already holds such an entry is right again after it is created anew.
