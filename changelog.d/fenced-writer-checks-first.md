---
section: Fixed
---
- Every change through a transaction whose commit has an unknown outcome reports that commit. A call that
  looked at another node first failed with a `NullPointerException`, and one at an unfit position
  with the refusal of the position (TXN-705).
