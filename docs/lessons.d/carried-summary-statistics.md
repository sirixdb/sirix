---
kind: note
---
## Replace records in every held lookup

When a transaction carries decoded records across commits, replacement must update every
lookup representation at the shared publication boundary. Test payload changes through key,
QName and local-name routes, including warmed indexes, borrowed readers and historical
isolation. Updating an existing shared bucket preserves its consumers without rebuilding
unrelated indexes. See [the carried-statistics postmortem](postmortems/carried-summary-statistics.md).
