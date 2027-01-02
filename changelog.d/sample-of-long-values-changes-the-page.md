---
section: Fixed
---
- A bulk load into a resource with FSST text keeps its long values. A load that was large enough to be written out before
  its commit lost every value of more than about 1,000 bytes on the pages it had written, or its commit failed.
