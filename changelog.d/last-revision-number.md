---
section: Changed
---
- **The last revision number is refused by name.** A resource that has reached revision 2,147,483,646 can be read
  but not changed, and opening a write transaction says so. Before, the number would have wrapped (FMT-247).
