---
section: Fixed
---
- **Empty member names in paths and queries.** A path, CAS or projection index can be made for a member with the name
  `""`: write `.""` for it in front of another step (`/[]/.""/b`) and nothing at the end (`/[]/`). A query no longer
  takes a member below an empty name, or below one named `__array__`, for a member of the record.
