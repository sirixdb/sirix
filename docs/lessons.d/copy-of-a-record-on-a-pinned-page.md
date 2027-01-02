---
kind: row
---
| A copy of a record counted as long as its page was not put into the log again; a page that a flush leaves there changes in place, without another put, so the old copy answered for the changed record. | A copy is good only while every way to change the original is known to end it. When a state is added in which the original changes in place, go through all copies. Test flushes at every step between two changes, not only long loads. | [Write-up](postmortems/copy-of-a-record-on-a-pinned-page.md), `CapturedRecordOfPinnedPageTest` |
