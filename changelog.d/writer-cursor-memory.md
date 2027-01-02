---
section: Fixed
---
- A move or a rename of an element at the moment when its page grows no longer leaves its attributes, or nodes below it, at their
  former paths. Path and CAS indexes missed them without an error. The DeweyIDs of a moved subtree were exposed to the same
  fault.
- A bulk import into a resource without child counts, with a projection index that exists before the load, no longer fails when
  the background flush is faster than the count of the records. The importing transaction can read its records before its
  commit, also those with long values.
