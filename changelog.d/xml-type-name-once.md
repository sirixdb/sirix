---
section: Changed
---
- **An XML commit that changes no name writes no name page.** The type name `xs:untyped` was counted up in all four name dictionaries by every write transaction and every commit. It is now entered once per resource. The stored counts of that name are 1 instead of the number of commits.
