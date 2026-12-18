---
section: Fixed
---
- **The HOT nightly read benchmarks dispose of their recorder-owned temporary databases after the profiled JVM exits, so directory removal does not inflate lookup allocations.**
