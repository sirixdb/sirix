---
section: Added
---
- Embedded JSON readers can prepare repeated valid-time point lookups for a sorted, disjoint root array. The lookup checks the selected revision's index roots before reusing interval bounds and node keys. With more than one valid-time index configured, a candidate the preparation declines no longer hides the shortcut from the remaining ones.
