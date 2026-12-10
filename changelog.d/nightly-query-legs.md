---
section: Added
---
- The nightly benchmarks now run whole queries: JSONBench Q1-Q5 on the 1M-event Bluesky corpus and ten
  ClickBench queries on 1,000,000 synthetic rows, against stores loaded before the night. Per query the
  dashboard's Queries group shows the bytes allocated by one execution (judged, measured with escape
  analysis off and no collector) and its CPU time (informational), and every answer is checked against
  reference answers computed with DuckDB; a wrong answer is recorded as rejected and fails the night.
  `JsonBenchRunMain` and `ClickBenchRunMain` gain `--probe FILE`, which writes each try's wall-clock
  time, process CPU time and allocated bytes.
