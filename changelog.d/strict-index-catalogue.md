---
section: Changed
---
- **An index catalogue has a version, and a name a reader does not know is refused.** `indexes/<revision>.xml`
  starts with `<indexes version="1">`. An unknown element or attribute, a missing one and a truth value other than
  `true` or `false` are refused instead of ignored, and `dbsetting.obj` is checked in the same way in every
  build, not only with assertions. An older engine can so never use an index whose definition it does not
  fully understand (CONF-115, CONF-103).
