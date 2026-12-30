---
section: Fixed
---
- JSON array projections now maintain only direct object elements as rows, including when mixed
  arrays are edited or replaced. Covering queries fall back to document reads when the source
  includes non-object elements, without preventing revisions from being committed.
