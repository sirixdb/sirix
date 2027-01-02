---
section: Changed
---
- **A name index over names with a long common prefix keeps its shape.** Its routing nodes could not name key bytes
  behind byte 255 together with earlier ones and were split over up to four more levels. The positions stored in a node
  now count from its first deciding byte (FMT-305).
