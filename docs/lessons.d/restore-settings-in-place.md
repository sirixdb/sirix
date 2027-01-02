---
kind: row
---
| A restore wrote the file that makes a directory a database last, but in place. A power loss left its name without its contents. | A file whose existence means "finished" has to appear with its contents: write it under another name, force it, rename it. Look for the other writer of the same file when one of them does so already. A test that ends the process cannot see this; one that looks at each forced file can. | [Write-up](postmortems/restore-settings-in-place.md), `UnfinishedRestoreTest` |
