---
section: Fixed
---
- A field that is added to an object and removed again in one transaction no longer marks its name as repeated for the
  object before it. Queries over such a field read more than they had to.
