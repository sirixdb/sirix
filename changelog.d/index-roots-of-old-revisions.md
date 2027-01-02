---
section: Fixed
---
- **A repeated query over old revisions reads no page again.** The roots of the temporal aggregates and of the change log, and the inner pages below them, stay in memory for each revision as those of all other indexes do. Before, each run read them from the file.
