---
section: Fixed
---
- **A write transaction that only looks names up writes no name page.** Every commit of a resource with a
  projection wrote one, because the path summary asks for names, and so did a commit after any other lookup of a
  name ([FMT-275](spec/FMT-disk-format.md#fmt-275--life-of-the-value-page)).
