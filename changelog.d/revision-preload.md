---
section: Fixed
---
- Opening a resource with a long revision history now loads revision metadata in bounded batches. This avoids repeated eviction scans over the full set of pending cache entries.
