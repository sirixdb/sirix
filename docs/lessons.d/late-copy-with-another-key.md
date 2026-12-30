---
kind: row
---
| A copy of a record that reads its page late was given another key, and its other fields then came from another record: `setNodeKey` was the one setter that did not detach the copy first. | What an object uses to find its late fields is part of what makes it late: detach before that changes. Test all setters by reflection and not by name, so that none can be left out. | [Late copy with another key](postmortems/late-copy-with-another-key.md), `RowCopyConformanceTest.aCopyIsFreeAfterEachChangeAndHasTheOtherFieldsOfItsPage` |
