---
section: Fixed
---
- HOT index range scans could skip matching keys when an endpoint fell between stored values. This affected JSON and XML CAS scans and JSON valid-time queries. Existing indexes need no rebuild.
