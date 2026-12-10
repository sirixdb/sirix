---
section: Changed
---
- The nightly benchmark dashboard at sirix.io/dashboard is now organised by workload, like Hardwood's:
  point reads, range reads over the axes, the HOT indexes, queries, writes, time travel and diff, plus
  one folded-away section of storage-component micro-benchmarks. Each workload is one card with its
  judged allocation chart and one CPU-time chart coloured by CPU class; a benchmark without a recorded
  night yet says so instead of drawing an empty chart. The page now looks like the rest of sirix.io,
  with its header, navigation, footer and dark palette, and a panel saying when the latest night was
  measured, on which commit and CPU class, and how many nights were recorded.
