---
kind: row
---
| A path-summary rename kept its own re-attribution algorithm beside the move remap and handled only elements and JSON members when it split a shared class; the renamed attribute got its element's path node, and a later removal deleted that node while other records named it. Only moves were compared with a fresh build. | Give a derived structure one re-attribution routine for every operation that changes paths, and check it after every kind of write against a rebuild from the data, including links in both directions and reference counts. A property that runs with the structure switched off does not test it. | [Path-summary rename write-up](postmortems/path-summary-shared-rename.md), `PathSummaryRenameRemoveTest`, `PathSummaryEditScriptPropertyTest` |
