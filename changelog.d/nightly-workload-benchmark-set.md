---
section: Changed
---
- The nightly benchmark set now covers the workloads the dashboard is being regrouped around: range
  reads by child axis over a 10,000-record array and by following axis from mid-document, a HOT CAS
  range scan of 1,000 keys, a PATH index scan and a NAME index point lookup (`HotIndexReadBenchmark`),
  typed CAS equality lookups, opening a transaction for one point read, durable commits of 1 and 64
  touched fields, point-in-time reads and one field's history across 5,001 revisions, and adjacent
  and hash-guided diffs. Every entry names its dashboard group; the storage-component
  micro-benchmarks keep running in a group of their own. A night now needs 10 fresh processes instead
  of 20, and the recorder's budget grows from 130 to 220 minutes for the larger set. The new series
  have no history and are judged once they have the recorded nights the trend rule needs.
