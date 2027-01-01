---
section: Fixed
---
- **An array or object read through an open writer as content of an update.** Inserting it failed, recursed without end
  or stored something else, because the writer read the content with the cursor it writes with.
