---
section: Fixed
---
- A transaction with `KEEP_OPEN_ASYNC_COMMIT` no longer gives up the background part of a commit that goes on or finishes at
  the moment its stall time runs out. Changes made after that commit were lost with an error, and the resource could be closed
  for writing although nothing had failed.
